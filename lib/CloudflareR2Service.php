<?php

declare(strict_types=1);

/**
 * Lightweight Cloudflare R2 (S3-compatible) client using AWS Signature Version 4
 * and PHP cURL with zero external Composer dependencies.
 *
 * Supports S3 Multipart Upload in both server-proxy mode (UploadPart via cURL)
 * and browser-direct mode (Presigned PUT URLs when bucket CORS is enabled).
 */
final class CloudflareR2Service
{
    private string $endpoint;
    private string $bucket;
    private string $accessKeyId;
    private string $secretAccessKey;
    private string $region;

    public function __construct(
        string $endpoint,
        string $bucket,
        string $accessKeyId,
        string $secretAccessKey,
        string $region = 'auto',
    ) {
        $this->endpoint = rtrim(trim($endpoint), '/');
        $this->bucket = trim($bucket);
        $this->accessKeyId = trim($accessKeyId);
        $this->secretAccessKey = trim($secretAccessKey);
        $this->region = trim($region) !== '' ? trim($region) : 'auto';
    }

    public function isConfigured(): bool
    {
        return $this->endpoint !== ''
            && $this->bucket !== ''
            && $this->accessKeyId !== ''
            && $this->secretAccessKey !== '';
    }

    public function getBucket(): string
    {
        return $this->bucket;
    }

    public function getEndpoint(): string
    {
        return $this->endpoint;
    }

    public function getRegion(): string
    {
        return $this->region;
    }

    /**
     * Start an S3 Multipart Upload and return its UploadId.
     *
     * @param array<string, string> $metadata Optional custom x-amz-meta-* headers (keys without prefix).
     */
    public function createMultipartUpload(
        string $objectKey,
        string $contentType = 'video/mp4',
        array $metadata = []
    ): string {
        $headers = [
            'content-type' => $contentType !== '' ? $contentType : 'application/octet-stream',
        ];
        foreach ($metadata as $k => $v) {
            $cleanKey = strtolower(preg_replace('/[^a-zA-Z0-9\-]/', '-', $k) ?? '');
            $cleanVal = preg_replace('/[^\x20-\x7E]/', '', trim($v)) ?? '';
            if ($cleanKey !== '' && $cleanVal !== '') {
                $headers['x-amz-meta-' . $cleanKey] = substr($cleanVal, 0, 256);
            }
        }

        [$status, $body] = $this->signedRequest(
            'POST',
            $objectKey,
            ['uploads' => ''],
            $headers,
            ''
        );

        if ($status < 200 || $status >= 300) {
            throw new RuntimeException("R2 CreateMultipartUpload failed ({$status}): " . $this->extractXmlError($body));
        }

        if (!preg_match('/<UploadId>([^<]+)<\/UploadId>/', $body, $m)) {
            throw new RuntimeException('R2 CreateMultipartUpload did not return an UploadId.');
        }

        return html_entity_decode($m[1], ENT_QUOTES | ENT_XML1, 'UTF-8');
    }

    /**
     * Stream a local chunk file directly to R2 as a multipart part and return its ETag.
     */
    public function uploadPartFromFile(
        string $objectKey,
        string $uploadId,
        int $partNumber,
        string $filePath
    ): string {
        if (!is_file($filePath)) {
            throw new RuntimeException('Chunk temporary file not found.');
        }

        $fileSize = filesize($filePath);
        if ($fileSize === false || $fileSize <= 0) {
            throw new RuntimeException('Chunk file is empty.');
        }

        $payloadHash = hash_file('sha256', $filePath);
        if ($payloadHash === false) {
            throw new RuntimeException('Unable to hash chunk file.');
        }

        $query = [
            'partNumber' => (string) $partNumber,
            'uploadId' => $uploadId,
        ];

        $url = $this->buildRequestUrl($objectKey, $query);
        $signedHeaders = $this->buildSignedHeaders(
            'PUT',
            $objectKey,
            $query,
            ['content-length' => (string) $fileSize],
            $payloadHash
        );

        $fp = fopen($filePath, 'rb');
        if ($fp === false) {
            throw new RuntimeException('Unable to open chunk file for streaming.');
        }

        $responseHeaders = [];
        $ch = curl_init($url);
        if ($ch === false) {
            fclose($fp);
            throw new RuntimeException('Unable to initialize cURL for R2 UploadPart.');
        }

        curl_setopt_array($ch, [
            CURLOPT_PUT => true,
            CURLOPT_INFILE => $fp,
            CURLOPT_INFILESIZE => $fileSize,
            CURLOPT_RETURNTRANSFER => true,
            CURLOPT_HTTPHEADER => $this->formatCurlHeaders($signedHeaders),
            CURLOPT_TIMEOUT => 300,
            CURLOPT_CONNECTTIMEOUT => 20,
            CURLOPT_HEADERFUNCTION => static function ($curl, string $headerLine) use (&$responseHeaders): int {
                $len = strlen($headerLine);
                $parts = explode(':', $headerLine, 2);
                if (count($parts) === 2) {
                    $responseHeaders[strtolower(trim($parts[0]))] = trim($parts[1]);
                }
                return $len;
            },
        ]);

        $raw = curl_exec($ch);
        $status = (int) curl_getinfo($ch, CURLINFO_HTTP_CODE);
        $curlErr = $raw === false ? curl_error($ch) : '';
        curl_close($ch);
        fclose($fp);

        if ($raw === false) {
            throw new RuntimeException("R2 UploadPart cURL error: {$curlErr}");
        }

        if ($status < 200 || $status >= 300) {
            throw new RuntimeException("R2 UploadPart failed ({$status}): " . $this->extractXmlError((string) $raw));
        }

        $etag = trim((string) ($responseHeaders['etag'] ?? ''));
        if ($etag === '') {
            throw new RuntimeException('R2 UploadPart succeeded without returning an ETag.');
        }

        return $this->normalizeEtag($etag);
    }

    /**
     * Generate a presigned PUT URL for uploading a single multipart chunk directly from the browser.
     * Requires CORS to be configured on the target R2 bucket.
     */
    public function presignUploadPartUrl(
        string $objectKey,
        string $uploadId,
        int $partNumber,
        int $expiresSeconds = 900
    ): string {
        $expiresSeconds = max(60, min(604800, $expiresSeconds));
        $now = time();
        $amzDate = gmdate('Ymd\THis\Z', $now);
        $dateStamp = gmdate('Ymd', $now);
        $scope = "{$dateStamp}/{$this->region}/s3/aws4_request";
        $host = $this->getHostHeader();
        $canonicalUri = $this->canonicalUri($objectKey);

        $query = [
            'X-Amz-Algorithm' => 'AWS4-HMAC-SHA256',
            'X-Amz-Credential' => "{$this->accessKeyId}/{$scope}",
            'X-Amz-Date' => $amzDate,
            'X-Amz-Expires' => (string) $expiresSeconds,
            'X-Amz-SignedHeaders' => 'host',
            'partNumber' => (string) $partNumber,
            'uploadId' => $uploadId,
        ];

        $canonicalQuery = $this->canonicalQueryString($query);
        $canonicalHeaders = "host:{$host}\n";
        $canonicalRequest = implode("\n", [
            'PUT',
            $canonicalUri,
            $canonicalQuery,
            $canonicalHeaders,
            'host',
            'UNSIGNED-PAYLOAD',
        ]);

        $stringToSign = implode("\n", [
            'AWS4-HMAC-SHA256',
            $amzDate,
            $scope,
            hash('sha256', $canonicalRequest),
        ]);

        $signature = hash_hmac('sha256', $stringToSign, $this->signingKey($dateStamp));

        return "{$this->endpoint}{$canonicalUri}?{$canonicalQuery}&X-Amz-Signature={$signature}";
    }

    /**
     * List already uploaded parts for an active multipart upload (for resume verification).
     *
     * @return array<int, string> Map of partNumber => ETag
     */
    public function listParts(string $objectKey, string $uploadId): array
    {
        $parts = [];
        $partNumberMarker = '';

        do {
            $query = ['uploadId' => $uploadId];
            if ($partNumberMarker !== '') {
                $query['part-number-marker'] = $partNumberMarker;
            }

            [$status, $body] = $this->signedRequest('GET', $objectKey, $query, [], '');
            if ($status === 404) {
                return [];
            }
            if ($status < 200 || $status >= 300) {
                throw new RuntimeException("R2 ListParts failed ({$status}): " . $this->extractXmlError($body));
            }

            if (preg_match_all('/<Part>.*?<PartNumber>(\d+)<\/PartNumber>.*?<ETag>([^<]+)<\/ETag>.*?<\/Part>/s', $body, $matches, PREG_SET_ORDER)) {
                foreach ($matches as $m) {
                    $pNum = (int) $m[1];
                    $etag = html_entity_decode($m[2], ENT_QUOTES | ENT_XML1, 'UTF-8');
                    $parts[$pNum] = $this->normalizeEtag($etag);
                }
            }

            $isTruncated = (bool) preg_match('/<IsTruncated>\s*true\s*<\/IsTruncated>/i', $body);
            if ($isTruncated && preg_match('/<NextPartNumberMarker>(\d+)<\/NextPartNumberMarker>/', $body, $nm)) {
                $partNumberMarker = $nm[1];
            } else {
                $partNumberMarker = '';
            }
        } while ($partNumberMarker !== '');

        ksort($parts);
        return $parts;
    }

    /**
     * Complete a multipart upload and finalize the object in R2.
     *
     * @param array<int, string> $parts Map of partNumber => ETag
     * @return array{etag: string, location: string}
     */
    public function completeMultipartUpload(string $objectKey, string $uploadId, array $parts): array
    {
        if (count($parts) === 0) {
            throw new RuntimeException('Cannot complete multipart upload without parts.');
        }

        ksort($parts, SORT_NUMERIC);

        $xmlParts = ['<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'];
        foreach ($parts as $partNumber => $etag) {
            $safeEtag = htmlspecialchars($this->normalizeEtag((string) $etag), ENT_XML1 | ENT_QUOTES, 'UTF-8');
            $xmlParts[] = "<Part><PartNumber>{$partNumber}</PartNumber><ETag>{$safeEtag}</ETag></Part>";
        }
        $xmlParts[] = '</CompleteMultipartUpload>';
        $payload = implode('', $xmlParts);

        [$status, $body] = $this->signedRequest(
            'POST',
            $objectKey,
            ['uploadId' => $uploadId],
            ['content-type' => 'application/xml'],
            $payload
        );

        if ($status < 200 || $status >= 300 || str_contains($body, '<Error>')) {
            throw new RuntimeException("R2 CompleteMultipartUpload failed ({$status}): " . $this->extractXmlError($body));
        }

        $etag = '';
        if (preg_match('/<ETag>([^<]+)<\/ETag>/', $body, $m)) {
            $etag = $this->normalizeEtag(html_entity_decode($m[1], ENT_QUOTES | ENT_XML1, 'UTF-8'));
        }

        $location = '';
        if (preg_match('/<Location>([^<]+)<\/Location>/', $body, $m)) {
            $location = html_entity_decode($m[1], ENT_QUOTES | ENT_XML1, 'UTF-8');
        }

        return [
            'etag' => $etag,
            'location' => $location,
        ];
    }

    /**
     * Abort an in-progress multipart upload to clean up uncompleted parts in R2.
     */
    public function abortMultipartUpload(string $objectKey, string $uploadId): void
    {
        if ($uploadId === '') {
            return;
        }
        try {
            $this->signedRequest('DELETE', $objectKey, ['uploadId' => $uploadId], [], '');
        } catch (Throwable) {
            // Best-effort cleanup
        }
    }

    /**
     * Best-effort delete of an object from R2.
     */
    public function deleteObject(string $objectKey): void
    {
        try {
            $this->signedRequest('DELETE', $objectKey, [], [], '');
        } catch (Throwable) {
            // Best-effort (client token may be write-only)
        }
    }

    /**
     * @param array<string, string> $query
     * @param array<string, string> $extraHeaders
     * @return array{0: int, 1: string, 2: array<string, string>}
     */
    private function signedRequest(
        string $method,
        string $objectKey,
        array $query,
        array $extraHeaders,
        string $payload
    ): array {
        $payloadHash = hash('sha256', $payload);
        if ($payload !== '') {
            $extraHeaders['content-length'] = (string) strlen($payload);
        }

        $url = $this->buildRequestUrl($objectKey, $query);
        $signedHeaders = $this->buildSignedHeaders($method, $objectKey, $query, $extraHeaders, $payloadHash);

        $responseHeaders = [];
        $ch = curl_init($url);
        if ($ch === false) {
            throw new RuntimeException('Unable to initialize cURL for R2 request.');
        }

        $opts = [
            CURLOPT_CUSTOMREQUEST => $method,
            CURLOPT_RETURNTRANSFER => true,
            CURLOPT_HTTPHEADER => $this->formatCurlHeaders($signedHeaders),
            CURLOPT_TIMEOUT => 60,
            CURLOPT_CONNECTTIMEOUT => 15,
            CURLOPT_HEADERFUNCTION => static function ($curl, string $headerLine) use (&$responseHeaders): int {
                $len = strlen($headerLine);
                $parts = explode(':', $headerLine, 2);
                if (count($parts) === 2) {
                    $responseHeaders[strtolower(trim($parts[0]))] = trim($parts[1]);
                }
                return $len;
            },
        ];

        if ($payload !== '') {
            $opts[CURLOPT_POSTFIELDS] = $payload;
        }

        curl_setopt_array($ch, $opts);
        $raw = curl_exec($ch);
        $status = (int) curl_getinfo($ch, CURLINFO_HTTP_CODE);
        $curlErr = $raw === false ? curl_error($ch) : '';
        curl_close($ch);

        if ($raw === false) {
            throw new RuntimeException("R2 cURL error: {$curlErr}");
        }

        return [$status, (string) $raw, $responseHeaders];
    }

    /**
     * @param array<string, string> $query
     * @param array<string, string> $extraHeaders
     * @return array<string, string>
     */
    private function buildSignedHeaders(
        string $method,
        string $objectKey,
        array $query,
        array $extraHeaders,
        string $payloadHash
    ): array {
        $now = time();
        $amzDate = gmdate('Ymd\THis\Z', $now);
        $dateStamp = gmdate('Ymd', $now);
        $scope = "{$dateStamp}/{$this->region}/s3/aws4_request";

        $headers = [
            'host' => $this->getHostHeader(),
            'x-amz-content-sha256' => $payloadHash,
            'x-amz-date' => $amzDate,
        ];
        foreach ($extraHeaders as $k => $v) {
            $headers[strtolower(trim($k))] = trim($v);
        }
        ksort($headers);

        $canonicalHeaders = '';
        $signedHeaderNames = [];
        foreach ($headers as $k => $v) {
            $normalizedVal = preg_replace('/\s+/', ' ', $v) ?? $v;
            $canonicalHeaders .= "{$k}:{$normalizedVal}\n";
            $signedHeaderNames[] = $k;
        }
        $signedHeadersStr = implode(';', $signedHeaderNames);

        $canonicalRequest = implode("\n", [
            strtoupper($method),
            $this->canonicalUri($objectKey),
            $this->canonicalQueryString($query),
            $canonicalHeaders,
            $signedHeadersStr,
            $payloadHash,
        ]);

        $stringToSign = implode("\n", [
            'AWS4-HMAC-SHA256',
            $amzDate,
            $scope,
            hash('sha256', $canonicalRequest),
        ]);

        $signature = hash_hmac('sha256', $stringToSign, $this->signingKey($dateStamp));
        $headers['authorization'] = "AWS4-HMAC-SHA256 Credential={$this->accessKeyId}/{$scope}, SignedHeaders={$signedHeadersStr}, Signature={$signature}";

        return $headers;
    }

    private function signingKey(string $dateStamp): string
    {
        $kDate = hash_hmac('sha256', $dateStamp, 'AWS4' . $this->secretAccessKey, true);
        $kRegion = hash_hmac('sha256', $this->region, $kDate, true);
        $kService = hash_hmac('sha256', 's3', $kRegion, true);
        return hash_hmac('sha256', 'aws4_request', $kService, true);
    }

    private function getHostHeader(): string
    {
        $parts = parse_url($this->endpoint);
        $host = (string) ($parts['host'] ?? '');
        if ($host === '') {
            throw new RuntimeException('Invalid R2_ENDPOINT URL.');
        }
        $port = isset($parts['port']) ? ':' . $parts['port'] : '';
        return $host . $port;
    }

    private function canonicalUri(string $objectKey): string
    {
        $encodedBucket = rawurlencode($this->bucket);
        $segments = explode('/', ltrim($objectKey, '/'));
        $encodedSegments = array_map(static fn(string $seg): string => rawurlencode($seg), $segments);
        return '/' . $encodedBucket . '/' . implode('/', $encodedSegments);
    }

    /**
     * @param array<string, string> $query
     */
    private function canonicalQueryString(array $query): string
    {
        if (count($query) === 0) {
            return '';
        }
        $pairs = [];
        foreach ($query as $k => $v) {
            $pairs[] = [rawurlencode((string) $k), rawurlencode((string) $v)];
        }
        usort($pairs, static function (array $a, array $b): int {
            $cmp = strcmp($a[0], $b[0]);
            return $cmp !== 0 ? $cmp : strcmp($a[1], $b[1]);
        });
        return implode('&', array_map(static fn(array $p): string => "{$p[0]}={$p[1]}", $pairs));
    }

    /**
     * @param array<string, string> $query
     */
    private function buildRequestUrl(string $objectKey, array $query): string
    {
        $uri = $this->canonicalUri($objectKey);
        $qs = $this->canonicalQueryString($query);
        return $qs !== '' ? "{$this->endpoint}{$uri}?{$qs}" : "{$this->endpoint}{$uri}";
    }

    /**
     * @param array<string, string> $headers
     * @return array<int, string>
     */
    private function formatCurlHeaders(array $headers): array
    {
        $out = [];
        foreach ($headers as $k => $v) {
            $out[] = "{$k}: {$v}";
        }
        // Prevent cURL from adding Expect: 100-continue which can stall on some proxies/R2 edges
        $out[] = 'Expect:';
        return $out;
    }

    private function normalizeEtag(string $etag): string
    {
        $trimmed = trim($etag);
        $unquoted = trim($trimmed, '"');
        return '"' . $unquoted . '"';
    }

    private function extractXmlError(string $body): string
    {
        $code = '';
        $message = '';
        if (preg_match('/<Code>([^<]+)<\/Code>/', $body, $m)) {
            $code = trim($m[1]);
        }
        if (preg_match('/<Message>([^<]+)<\/Message>/', $body, $m)) {
            $message = trim($m[1]);
        }
        if ($code !== '' || $message !== '') {
            return trim("{$code}: {$message}", ': ');
        }
        return substr(trim(strip_tags($body)), 0, 240);
    }
}
