<?php

declare(strict_types=1);

/**
 * Lightweight Google Drive API v3 client (OAuth2 Refresh Token + Resumable Upload)
 * using PHP cURL with zero external Composer dependencies.
 */
final class GoogleDriveService
{
    private string $clientId;
    private string $clientSecret;
    private string $refreshToken;
    private string $rootFolderId;
    private ?string $accessToken = null;

    public function __construct(
        string $clientId,
        string $clientSecret,
        string $refreshToken,
        string $rootFolderId = '',
    ) {
        $this->clientId = trim($clientId);
        $this->clientSecret = trim($clientSecret);
        $this->refreshToken = trim($refreshToken);
        $this->rootFolderId = trim($rootFolderId);
    }

    public function isConfigured(): bool
    {
        return $this->clientId !== ''
            && $this->clientSecret !== ''
            && $this->refreshToken !== '';
    }

    public function getRootFolderId(): string
    {
        return $this->rootFolderId;
    }

    public function getAccessToken(): string
    {
        if ($this->accessToken !== null) {
            return $this->accessToken;
        }

        $ch = curl_init('https://oauth2.googleapis.com/token');
        if ($ch === false) {
            throw new RuntimeException('Unable to initialize cURL for OAuth2.');
        }

        curl_setopt_array($ch, [
            CURLOPT_POST => true,
            CURLOPT_RETURNTRANSFER => true,
            CURLOPT_POSTFIELDS => http_build_query([
                'client_id' => $this->clientId,
                'client_secret' => $this->clientSecret,
                'refresh_token' => $this->refreshToken,
                'grant_type' => 'refresh_token',
            ]),
            CURLOPT_TIMEOUT => 20,
            CURLOPT_CONNECTTIMEOUT => 10,
        ]);

        $raw = curl_exec($ch);
        $status = (int) curl_getinfo($ch, CURLINFO_HTTP_CODE);
        if ($raw === false) {
            $err = curl_error($ch);
            curl_close($ch);
            throw new RuntimeException("OAuth2 cURL error: {$err}");
        }
        curl_close($ch);

        $data = json_decode((string) $raw, true);
        if ($status < 200 || $status >= 300 || empty($data['access_token'])) {
            $msg = is_array($data) ? ($data['error_description'] ?? $data['error'] ?? (string) $raw) : (string) $raw;
            throw new RuntimeException("Google OAuth2 failed ({$status}): {$msg}");
        }

        $this->accessToken = (string) $data['access_token'];
        return $this->accessToken;
    }

    public function ensureFolder(string $name, ?string $parentId = null): string
    {
        $token = $this->getAccessToken();
        $escapedName = str_replace(["\\", "'"], ["\\\\", "\\'"], $name);

        $qParts = [
            "name = '{$escapedName}'",
            "mimeType = 'application/vnd.google-apps.folder'",
            'trashed = false',
        ];
        if ($parentId !== null && $parentId !== '') {
            $qParts[] = "'{$parentId}' in parents";
        }

        $queryUrl = 'https://www.googleapis.com/drive/v3/files?' . http_build_query([
            'q' => implode(' and ', $qParts),
            'fields' => 'files(id,name)',
            'pageSize' => 1,
            'supportsAllDrives' => 'true',
            'includeItemsFromAllDrives' => 'true',
        ]);

        [$status, $body] = $this->jsonCurl('GET', $queryUrl, [
            "Authorization: Bearer {$token}",
        ]);
        if ($status >= 200 && $status < 300) {
            $decoded = json_decode($body, true);
            if (!empty($decoded['files'][0]['id'])) {
                return (string) $decoded['files'][0]['id'];
            }
        }

        $meta = [
            'name' => $name,
            'mimeType' => 'application/vnd.google-apps.folder',
        ];
        if ($parentId !== null && $parentId !== '') {
            $meta['parents'] = [$parentId];
        }

        $createUrl = 'https://www.googleapis.com/drive/v3/files?supportsAllDrives=true&fields=id';
        [$cStatus, $cBody] = $this->jsonCurl('POST', $createUrl, [
            "Authorization: Bearer {$token}",
            'Content-Type: application/json; charset=UTF-8',
        ], json_encode($meta, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE));

        $cData = json_decode($cBody, true);
        if ($cStatus < 200 || $cStatus >= 300 || empty($cData['id'])) {
            throw new RuntimeException("Failed to create Drive folder '{$name}' ({$cStatus}): {$cBody}");
        }

        return (string) $cData['id'];
    }

    public function createResumableUpload(
        string $filename,
        string $mimeType,
        int $totalBytes,
        ?string $parentFolderId,
        string $browserOrigin = '',
    ): string {
        $token = $this->getAccessToken();
        $url = 'https://www.googleapis.com/upload/drive/v3/files?uploadType=resumable&supportsAllDrives=true&fields=id,name,webViewLink';

        $metadata = ['name' => $filename];
        if ($parentFolderId !== null && $parentFolderId !== '') {
            $metadata['parents'] = [$parentFolderId];
        }
        $payload = json_encode($metadata, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);

        $headers = [
            "Authorization: Bearer {$token}",
            'Content-Type: application/json; charset=UTF-8',
            "X-Upload-Content-Type: {$mimeType}",
            "X-Upload-Content-Length: {$totalBytes}",
        ];
        if ($browserOrigin !== '') {
            $headers[] = "Origin: {$browserOrigin}";
        }

        $ch = curl_init($url);
        if ($ch === false) {
            throw new RuntimeException('Unable to initialize cURL.');
        }

        curl_setopt_array($ch, [
            CURLOPT_POST => true,
            CURLOPT_RETURNTRANSFER => true,
            CURLOPT_HEADER => true,
            CURLOPT_HTTPHEADER => $headers,
            CURLOPT_POSTFIELDS => $payload,
            CURLOPT_TIMEOUT => 30,
            CURLOPT_CONNECTTIMEOUT => 10,
        ]);

        $raw = curl_exec($ch);
        if ($raw === false) {
            $err = curl_error($ch);
            curl_close($ch);
            throw new RuntimeException("Drive resumable init cURL error: {$err}");
        }

        $status = (int) curl_getinfo($ch, CURLINFO_HTTP_CODE);
        $headerSize = (int) curl_getinfo($ch, CURLINFO_HEADER_SIZE);
        curl_close($ch);

        $rawHeaders = substr((string) $raw, 0, $headerSize);
        $respBody = substr((string) $raw, $headerSize);

        if ($status < 200 || $status >= 300) {
            throw new RuntimeException("Drive resumable init failed ({$status}): {$respBody}");
        }

        if (preg_match('/^Location:\s*(.+)$/mi', $rawHeaders, $m)) {
            return trim($m[1]);
        }

        throw new RuntimeException('Google Drive response missing Location header.');
    }

    public function deleteFile(string $fileId): void
    {
        $cleanId = trim($fileId);
        if ($cleanId === '') {
            return;
        }

        $token = $this->getAccessToken();
        $url = 'https://www.googleapis.com/drive/v3/files/' . rawurlencode($cleanId) . '?supportsAllDrives=true';
        [$status, $body] = $this->jsonCurl('DELETE', $url, [
            "Authorization: Bearer {$token}",
        ]);

        // 204/200 = deleted, 404 = already deleted/missing on Drive
        if ($status === 204 || $status === 200 || $status === 404) {
            return;
        }

        throw new RuntimeException("Failed to delete Drive file ({$status}): {$body}");
    }

    /**
     * @param  array<int, string>  $headers
     * @return array{0:int, 1:string}
     */
    private function jsonCurl(string $method, string $url, array $headers, ?string $body = null): array
    {
        $ch = curl_init($url);
        if ($ch === false) {
            throw new RuntimeException('Unable to initialize cURL.');
        }

        curl_setopt_array($ch, [
            CURLOPT_CUSTOMREQUEST => $method,
            CURLOPT_RETURNTRANSFER => true,
            CURLOPT_HTTPHEADER => $headers,
            CURLOPT_TIMEOUT => 20,
            CURLOPT_CONNECTTIMEOUT => 10,
        ]);
        if ($body !== null) {
            curl_setopt($ch, CURLOPT_POSTFIELDS, $body);
        }

        $raw = curl_exec($ch);
        if ($raw === false) {
            $err = curl_error($ch);
            curl_close($ch);
            throw new RuntimeException("cURL error: {$err}");
        }
        $status = (int) curl_getinfo($ch, CURLINFO_HTTP_CODE);
        curl_close($ch);

        return [$status, (string) $raw];
    }
}
