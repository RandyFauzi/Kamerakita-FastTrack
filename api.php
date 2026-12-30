<?php

declare(strict_types=1);

require_once __DIR__ . '/lib/Env.php';
require_once __DIR__ . '/lib/TasksCatalog.php';
require_once __DIR__ . '/lib/GoogleDriveService.php';
require_once __DIR__ . '/lib/CloudflareR2Service.php';

Env::load(__DIR__ . '/.env');

header('Content-Type: application/json; charset=utf-8');
header('X-Content-Type-Options: nosniff');

const DEFAULT_CHUNK_SIZE = 8388608;    // 8 MB (Google Drive resumable default)
const R2_PROXY_CHUNK_SIZE = 6291456;   // 6 MB (>= 5 MB S3 min, safely under PHP 8M upload_max_filesize)
const R2_DIRECT_CHUNK_SIZE = 16777216; // 16 MB (fewer HTTP round-trips when browser uploads directly to R2)
const DATA_DIR = __DIR__ . '/data';
const SESSIONS_DIR = DATA_DIR . '/sessions';
const SUBMISSIONS_FILE = DATA_DIR . '/submissions.jsonl';
const WORKERS_FILE = DATA_DIR . '/workers.json';
const SETTINGS_FILE = DATA_DIR . '/settings.json';
const QUEUE_FILE = DATA_DIR . '/upload_queue.json';
const SIGNED_PDFS_DIR = DATA_DIR . '/signed_pdfs';
const LOCAL_STORAGE_DIR = __DIR__ . '/storage';
const FALLBACK_DEFAULT_BATCH = 'batch-02';
const DEFAULT_MAX_PROXY_SLOTS = 8;
const QUEUE_ACTIVE_TTL_SEC = 90;
const QUEUE_WAIT_TTL_SEC = 45;

function getMaxProxySlots(): int
{
    $val = (int) Env::get('MAX_CONCURRENT_PROXY_UPLOADS', (string) DEFAULT_MAX_PROXY_SLOTS);
    return max(1, min(100, $val));
}

/**
 * Atomic read-modify-write for the FIFO upload slot queue using flock(LOCK_EX).
 * Automatically prunes stale active slots (>90s without chunk heartbeat) and stale waiters (>45s).
 *
 * @param callable(array{active: array<string, int>, waiting: array<int, array{id: string, ts: int}>}, int): array<string, mixed> $fn
 * @return array<string, mixed>
 */
function withUploadQueueLock(callable $fn): array
{
    ensureDir(DATA_DIR);
    $fp = fopen(QUEUE_FILE, 'c+b');
    if ($fp === false) {
        return ['granted' => true, 'position' => 0, 'waiting_count' => 0, 'active_count' => 0, 'max_slots' => getMaxProxySlots()];
    }
    try {
        flock($fp, LOCK_EX);
        rewind($fp);
        $raw = stream_get_contents($fp);
        $state = is_string($raw) && trim($raw) !== '' ? json_decode($raw, true) : null;
        if (!is_array($state)) {
            $state = ['active' => [], 'waiting' => []];
        }
        $now = time();

        // Prune stale active slots
        $active = [];
        if (is_array($state['active'] ?? null)) {
            foreach ($state['active'] as $sid => $ts) {
                if (($now - (int) $ts) <= QUEUE_ACTIVE_TTL_SEC) {
                    $active[(string) $sid] = (int) $ts;
                }
            }
        }

        // Prune stale waiters (and deduplicate)
        $waiting = [];
        $seenWait = [];
        if (is_array($state['waiting'] ?? null)) {
            foreach ($state['waiting'] as $entry) {
                if (!is_array($entry)) {
                    continue;
                }
                $sid = (string) ($entry['id'] ?? '');
                $ts = (int) ($entry['ts'] ?? 0);
                if ($sid === '' || isset($active[$sid]) || isset($seenWait[$sid])) {
                    continue;
                }
                if (($now - $ts) <= QUEUE_WAIT_TTL_SEC) {
                    $seenWait[$sid] = true;
                    $waiting[] = ['id' => $sid, 'ts' => $ts];
                }
            }
        }

        $cleanState = ['active' => $active, 'waiting' => $waiting];
        $result = $fn($cleanState, $now);
        $nextState = $result['_state'] ?? $cleanState;
        unset($result['_state']);

        rewind($fp);
        ftruncate($fp, 0);
        fwrite($fp, json_encode($nextState, JSON_UNESCAPED_SLASHES));
        fflush($fp);
        flock($fp, LOCK_UN);
        return $result;
    } finally {
        fclose($fp);
    }
}

/**
 * Request or refresh a FIFO upload slot for a proxy session.
 *
 * @return array<string, mixed>
 */
function queueAcquireSlot(string $sessionId): array
{
    $maxSlots = getMaxProxySlots();
    return withUploadQueueLock(static function (array $state, int $now) use ($sessionId, $maxSlots): array {
        $active = $state['active'];
        $waiting = $state['waiting'];

        // Already holds an active slot
        if (isset($active[$sessionId])) {
            $active[$sessionId] = $now;
            return [
                '_state' => ['active' => $active, 'waiting' => $waiting],
                'granted' => true,
                'position' => 0,
                'active_count' => count($active),
                'waiting_count' => count($waiting),
                'max_slots' => $maxSlots,
            ];
        }

        // Find current position in waiting list (if any)
        $waitIdx = -1;
        foreach ($waiting as $idx => $entry) {
            if ($entry['id'] === $sessionId) {
                $waitIdx = $idx;
                $waiting[$idx]['ts'] = $now;
                break;
            }
        }

        // Promote if capacity is available and caller is at head of queue (or queue is empty)
        $freeSlots = $maxSlots - count($active);
        if ($freeSlots > 0 && ($waitIdx === -1 ? count($waiting) < $freeSlots : $waitIdx < $freeSlots)) {
            if ($waitIdx !== -1) {
                array_splice($waiting, $waitIdx, 1);
            }
            $active[$sessionId] = $now;
            return [
                '_state' => ['active' => $active, 'waiting' => $waiting],
                'granted' => true,
                'position' => 0,
                'active_count' => count($active),
                'waiting_count' => count($waiting),
                'max_slots' => $maxSlots,
            ];
        }

        // Enqueue at tail if not already waiting
        if ($waitIdx === -1) {
            $waiting[] = ['id' => $sessionId, 'ts' => $now];
            $waitIdx = count($waiting) - 1;
        }

        return [
            '_state' => ['active' => $active, 'waiting' => $waiting],
            'granted' => false,
            'position' => $waitIdx + 1,
            'active_count' => count($active),
            'waiting_count' => count($waiting),
            'max_slots' => $maxSlots,
            'retry_after_ms' => 3000,
        ];
    });
}

function queueTouchSlot(string $sessionId): void
{
    withUploadQueueLock(static function (array $state, int $now) use ($sessionId): array {
        if (isset($state['active'][$sessionId])) {
            $state['active'][$sessionId] = $now;
        }
        return ['_state' => $state];
    });
}

function queueReleaseSlot(string $sessionId): void
{
    withUploadQueueLock(static function (array $state) use ($sessionId): array {
        unset($state['active'][$sessionId]);
        $state['waiting'] = array_values(array_filter(
            $state['waiting'],
            static fn(array $e): bool => ($e['id'] ?? '') !== $sessionId
        ));
        return ['_state' => $state];
    });
}

function resolveChunkSize(string $driver): int
{
    $envOverride = (int) Env::get('R2_CHUNK_SIZE', '0');
    if ($envOverride >= 5242880 && $envOverride <= 67108864 && ($driver === 'r2_proxy' || $driver === 'r2_direct')) {
        return $envOverride;
    }
    if ($driver === 'r2_direct') {
        return R2_DIRECT_CHUNK_SIZE;
    }
    if ($driver === 'r2_proxy' || $driver === 'server_chunks') {
        return R2_PROXY_CHUNK_SIZE;
    }
    return DEFAULT_CHUNK_SIZE;
}

function uploadErrorMessage(int $code): string
{
    return match ($code) {
        UPLOAD_ERR_INI_SIZE => 'Ukuran chunk melebihi batas upload_max_filesize di PHP hosting. Naikkan upload_max_filesize >= 16M atau kecilkan R2_CHUNK_SIZE.',
        UPLOAD_ERR_FORM_SIZE => 'Ukuran chunk melebihi batas form upload.',
        UPLOAD_ERR_PARTIAL => 'Chunk hanya terupload sebagian (koneksi terputus).',
        UPLOAD_ERR_NO_FILE => 'Data chunk tidak diterima oleh server.',
        UPLOAD_ERR_NO_TMP_DIR => 'Folder temporary PHP tidak tersedia di server.',
        UPLOAD_ERR_CANT_WRITE => 'Server gagal menulis file chunk ke disk temporary.',
        default => "Chunk upload gagal (kode error PHP: {$code}).",
    };
}

function jsonResponse(array $data, int $status = 200): never
{
    http_response_code($status);
    echo json_encode($data, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
    exit;
}

function requireAdminPin(bool $allowQueryPin = false): void
{
    $adminPin = Env::get('ADMIN_PIN', '123123');
    $providedPin = (string) ($_SERVER['HTTP_X_ADMIN_PIN'] ?? ($allowQueryPin ? ($_GET['pin'] ?? '') : ''));
    if ($adminPin === '' || !hash_equals($adminPin, $providedPin)) {
        jsonResponse(['error' => 'PIN admin salah.'], 401);
    }
}

function normalizeWorkerId(string $id): string
{
    return strtoupper(mb_substr(trim($id), 0, 64));
}

function safeWorkerFileSlug(string $workerId): string
{
    $slug = preg_replace('/[^A-Za-z0-9\-_]+/', '_', trim($workerId)) ?? '';
    return $slug !== '' ? $slug : 'worker';
}

/**
 * @return array<string, array<string, mixed>>
 */
function loadRawWorkers(): array
{
    if (!is_file(WORKERS_FILE)) {
        return [];
    }
    $raw = file_get_contents(WORKERS_FILE);
    if ($raw === false || trim($raw) === '') {
        return [];
    }
    $decoded = json_decode($raw, true);
    return is_array($decoded) ? $decoded : [];
}

/**
 * @param array<string, array<string, mixed>> $workers
 */
function saveRawWorkers(array $workers): void
{
    ensureDir(DATA_DIR);
    file_put_contents(
        WORKERS_FILE,
        json_encode($workers, JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE),
        LOCK_EX
    );
}

/**
 * Sync workers map with submissions.jsonl (grouped by custom_id) and return sorted list.
 *
 * @return array<int, array<string, mixed>>
 */
function loadWorkersSynced(): array
{
    $workers = loadRawWorkers();
    $statsByWorker = [];
    $changed = false;

    if (is_file(SUBMISSIONS_FILE)) {
        $lines = file(SUBMISSIONS_FILE, FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) ?: [];
        foreach ($lines as $line) {
            $row = json_decode($line, true);
            if (!is_array($row)) {
                continue;
            }
            $wid = normalizeWorkerId((string) ($row['custom_id'] ?? ''));
            if ($wid === '') {
                continue;
            }
            if (!isset($statsByWorker[$wid])) {
                $statsByWorker[$wid] = [
                    'video_count' => 0,
                    'full_name' => '',
                    'city' => '',
                ];
            }
            $statsByWorker[$wid]['video_count']++;
            if ($statsByWorker[$wid]['full_name'] === '' && !empty($row['full_name'])) {
                $statsByWorker[$wid]['full_name'] = trim((string) $row['full_name']);
            }
            if ($statsByWorker[$wid]['city'] === '' && !empty($row['city'])) {
                $statsByWorker[$wid]['city'] = trim((string) $row['city']);
            }
        }
    }

    foreach ($statsByWorker as $wid => $st) {
        if (!isset($workers[$wid]) || !is_array($workers[$wid])) {
            $workers[$wid] = [
                'worker_id' => $wid,
                'full_name' => $st['full_name'],
                'signing_link' => '',
                'is_signed' => false,
                'signed_at' => null,
                'signed_pdf_filename' => '',
                'signed_pdf_file' => '',
                'notes' => '',
                'updated_at' => gmdate('c'),
            ];
            $changed = true;
        } elseif (($workers[$wid]['full_name'] ?? '') === '' && $st['full_name'] !== '') {
            $workers[$wid]['full_name'] = $st['full_name'];
            $changed = true;
        }
    }

    if ($changed) {
        saveRawWorkers($workers);
    }

    $list = [];
    foreach ($workers as $wid => $w) {
        if (!is_array($w)) {
            continue;
        }
        $pdfFile = (string) ($w['signed_pdf_file'] ?? '');
        $hasPdf = $pdfFile !== '' && is_file(SIGNED_PDFS_DIR . '/' . basename($pdfFile));
        $st = $statsByWorker[$wid] ?? ['video_count' => 0, 'city' => ''];
        $list[] = [
            'worker_id' => $wid,
            'full_name' => (string) ($w['full_name'] ?? ''),
            'signing_link' => (string) ($w['signing_link'] ?? ''),
            'is_signed' => (bool) ($w['is_signed'] ?? false),
            'signed_at' => $w['signed_at'] ?? null,
            'signed_pdf_filename' => (string) ($w['signed_pdf_filename'] ?? ''),
            'has_signed_pdf' => $hasPdf,
            'video_count' => (int) $st['video_count'],
            'city' => (string) ($st['city'] ?? ''),
            'notes' => (string) ($w['notes'] ?? ''),
            'updated_at' => (string) ($w['updated_at'] ?? ''),
        ];
    }

    usort($list, static fn(array $a, array $b): int => strnatcasecmp($a['worker_id'], $b['worker_id']));
    return $list;
}

/**
 * Fast read of workers.json without scanning submissions.jsonl on every public page load.
 * Falls back to loadWorkersSynced() only if workers.json does not exist yet.
 *
 * @return array<int, array<string, mixed>>
 */
function loadWorkersFast(): array
{
    if (!is_file(WORKERS_FILE)) {
        return loadWorkersSynced();
    }
    $workers = loadRawWorkers();
    $list = [];
    foreach ($workers as $wid => $w) {
        if (!is_array($w)) {
            continue;
        }
        $pdfFile = (string) ($w['signed_pdf_file'] ?? '');
        $hasPdf = $pdfFile !== '' && is_file(SIGNED_PDFS_DIR . '/' . basename($pdfFile));
        $list[] = [
            'worker_id' => $wid,
            'full_name' => (string) ($w['full_name'] ?? ''),
            'signing_link' => (string) ($w['signing_link'] ?? ''),
            'is_signed' => (bool) ($w['is_signed'] ?? false),
            'signed_at' => $w['signed_at'] ?? null,
            'signed_pdf_filename' => (string) ($w['signed_pdf_filename'] ?? ''),
            'has_signed_pdf' => $hasPdf,
        ];
    }
    usort($list, static fn(array $a, array $b): int => strnatcasecmp($a['worker_id'], $b['worker_id']));
    return $list;
}

/**
 * @param array<string, mixed> $w
 * @return array<string, mixed>
 */
function toPublicWorker(array $w): array
{
    $link = trim((string) ($w['signing_link'] ?? ''));
    return [
        'worker_id' => $w['worker_id'],
        'full_name' => $w['full_name'],
        'has_signing_link' => $link !== '',
        'signing_link' => $link,
        'is_signed' => (bool) $w['is_signed'],
        'has_signed_pdf' => (bool) $w['has_signed_pdf'],
        'signed_pdf_filename' => (string) ($w['signed_pdf_filename'] ?? ''),
        'signed_at' => $w['signed_at'] ?? null,
    ];
}

function readJsonBody(): array
{
    $raw = file_get_contents('php://input');
    if ($raw === false || trim($raw) === '') {
        return [];
    }
    $decoded = json_decode($raw, true);
    return is_array($decoded) ? $decoded : [];
}

function slugify(string $value, string $fallback = 'item'): string
{
    $slug = strtolower(trim($value));
    $slug = preg_replace('/[^a-z0-9]+/', '-', $slug) ?? '';
    $slug = trim($slug, '-');
    return $slug !== '' ? substr($slug, 0, 64) : $fallback;
}

function generateUuidV4(): string
{
    $bytes = random_bytes(16);
    $bytes[6] = chr((ord($bytes[6]) & 0x0f) | 0x40);
    $bytes[8] = chr((ord($bytes[8]) & 0x3f) | 0x80);
    return vsprintf('%s%s-%s-%s-%s-%s%s%s', str_split(bin2hex($bytes), 4));
}

function ensureDir(string $dir): void
{
    if (!is_dir($dir) && !mkdir($dir, 0755, true) && !is_dir($dir)) {
        throw new RuntimeException("Unable to create directory: {$dir}");
    }
}

function formatDuration(int $seconds): string
{
    $h = intdiv($seconds, 3600);
    $m = intdiv($seconds % 3600, 60);
    $s = $seconds % 60;
    if ($h > 0) {
        return sprintf('%02d:%02d:%02d', $h, $m, $s);
    }
    return sprintf('%02d:%02d', $m, $s);
}

function createDriveClient(): GoogleDriveService
{
    return new GoogleDriveService(
        Env::get('GOOGLE_CLIENT_ID'),
        Env::get('GOOGLE_CLIENT_SECRET'),
        Env::get('GOOGLE_REFRESH_TOKEN'),
        Env::get('GOOGLE_DRIVE_ROOT_FOLDER_ID'),
    );
}

function createR2Client(): CloudflareR2Service
{
    return new CloudflareR2Service(
        Env::get('R2_ENDPOINT'),
        Env::get('R2_BUCKET'),
        Env::get('R2_ACCESS_KEY_ID'),
        Env::get('R2_SECRET_ACCESS_KEY'),
        Env::get('R2_REGION', 'auto'),
    );
}

function sanitizeBatchName(string $batch): string
{
    $clean = trim($batch);
    $clean = preg_replace('/[^A-Za-z0-9._\-]+/', '-', $clean) ?? '';
    $clean = trim($clean, '.-_');
    if ($clean === '') {
        return FALLBACK_DEFAULT_BATCH;
    }
    return substr($clean, 0, 64);
}

function sanitizeOriginalFilename(string $filename, string $fallbackExt = 'mp4'): string
{
    $base = basename(str_replace('\\', '/', trim($filename)));
    $base = preg_replace('/[\x00-\x1F\x7F\/\\\\]+/', '', $base) ?? '';
    $base = trim($base, ". \t\n\r\0\x0B");
    if ($base === '' || $base === '.' || $base === '..') {
        return 'video_' . gmdate('Ymd_His') . '.' . $fallbackExt;
    }
    if (mb_strlen($base) > 180) {
        $ext = pathinfo($base, PATHINFO_EXTENSION);
        $nameOnly = pathinfo($base, PATHINFO_FILENAME);
        $base = mb_substr($nameOnly, 0, 165) . ($ext !== '' ? '.' . $ext : '.' . $fallbackExt);
    }
    return $base;
}

/**
 * @return array{active_batch: string, r2_upload_mode: string, updated_at: string}
 */
function loadSettings(): array
{
    $envBatch = sanitizeBatchName(Env::get('R2_DEFAULT_BATCH', FALLBACK_DEFAULT_BATCH));
    $envMode = strtolower(trim(Env::get('R2_UPLOAD_MODE', 'proxy')));
    if (!in_array($envMode, ['proxy', 'direct'], true)) {
        $envMode = 'proxy';
    }

    $defaults = [
        'active_batch' => $envBatch,
        'r2_upload_mode' => $envMode,
        'updated_at' => '',
    ];

    if (!is_file(SETTINGS_FILE)) {
        return $defaults;
    }

    $raw = file_get_contents(SETTINGS_FILE);
    if ($raw === false || trim($raw) === '') {
        return $defaults;
    }

    $decoded = json_decode($raw, true);
    if (!is_array($decoded)) {
        return $defaults;
    }

    $batch = isset($decoded['active_batch']) && trim((string) $decoded['active_batch']) !== ''
        ? sanitizeBatchName((string) $decoded['active_batch'])
        : $defaults['active_batch'];

    $mode = strtolower(trim((string) ($decoded['r2_upload_mode'] ?? $defaults['r2_upload_mode'])));
    if (!in_array($mode, ['proxy', 'direct'], true)) {
        $mode = $defaults['r2_upload_mode'];
    }

    return [
        'active_batch' => $batch,
        'r2_upload_mode' => $mode,
        'updated_at' => (string) ($decoded['updated_at'] ?? ''),
    ];
}

/**
 * @param array{active_batch: string, r2_upload_mode: string, updated_at?: string} $settings
 */
function saveSettings(array $settings): void
{
    ensureDir(DATA_DIR);
    $payload = [
        'active_batch' => sanitizeBatchName($settings['active_batch']),
        'r2_upload_mode' => in_array($settings['r2_upload_mode'], ['proxy', 'direct'], true)
            ? $settings['r2_upload_mode']
            : 'proxy',
        'updated_at' => gmdate('c'),
    ];
    file_put_contents(
        SETTINGS_FILE,
        json_encode($payload, JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE),
        LOCK_EX
    );
}

/**
 * Safely read-modify-write a session JSON file under an exclusive file lock
 * so parallel upload_part requests never clobber each other's ETags.
 *
 * @param callable(array<string, mixed>): array<string, mixed> $mutator
 * @return array<string, mixed>
 */
function updateSessionFileLocked(string $sessionFile, callable $mutator): array
{
    $fp = fopen($sessionFile, 'c+b');
    if ($fp === false) {
        throw new RuntimeException('Cannot open session file for update.');
    }
    try {
        if (!flock($fp, LOCK_EX)) {
            throw new RuntimeException('Cannot lock session file.');
        }
        rewind($fp);
        $raw = stream_get_contents($fp);
        $session = is_string($raw) && trim($raw) !== '' ? json_decode($raw, true) : null;
        if (!is_array($session)) {
            throw new RuntimeException('Corrupted session state.');
        }
        $updated = $mutator($session);
        rewind($fp);
        ftruncate($fp, 0);
        fwrite($fp, json_encode($updated, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE));
        fflush($fp);
        flock($fp, LOCK_UN);
        return $updated;
    } finally {
        fclose($fp);
    }
}

/**
 * Check if a file with the same worker/filename/size was already submitted.
 *
 * @return array<string, mixed>|null
 */
function findDuplicateSubmission(
    string $workerId,
    string $originalFilename,
    int $totalBytes,
    string $taskName = ''
): ?array {
    if (!is_file(SUBMISSIONS_FILE) || $originalFilename === '' || $totalBytes <= 0) {
        return null;
    }
    $normWorker = normalizeWorkerId($workerId);
    $normFile = strtolower(basename(str_replace('\\', '/', $originalFilename)));

    $lines = file(SUBMISSIONS_FILE, FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) ?: [];
    foreach (array_reverse($lines) as $line) {
        $row = json_decode($line, true);
        if (!is_array($row)) {
            continue;
        }
        $rowFile = strtolower(basename(str_replace('\\', '/', (string) ($row['original_filename'] ?? ''))));
        $rowBytes = (int) ($row['total_bytes'] ?? 0);
        if ($rowFile !== $normFile || $rowBytes !== $totalBytes) {
            continue;
        }
        $rowWorker = normalizeWorkerId((string) ($row['custom_id'] ?? $row['worker_id'] ?? ''));
        if ($normWorker !== '' && $rowWorker !== '' && $rowWorker !== $normWorker) {
            continue;
        }
        if ($taskName !== '' && !empty($row['task_name']) && strcasecmp((string) $row['task_name'], $taskName) !== 0 && $normWorker === '') {
            continue;
        }
        return [
            'id' => $row['id'] ?? '',
            'created_at' => $row['created_at'] ?? '',
            'batch' => $row['batch'] ?? '',
            'worker_id' => $rowWorker,
            'task_name' => $row['task_name'] ?? '',
            'original_filename' => $row['original_filename'] ?? '',
            'r2_key' => $row['r2_key'] ?? '',
        ];
    }
    return null;
}

function detectBrowserOrigin(): string
{
    $origin = trim((string) ($_SERVER['HTTP_ORIGIN'] ?? ''));
    if ($origin !== '') {
        return $origin;
    }
    $scheme = (!empty($_SERVER['HTTPS']) && $_SERVER['HTTPS'] !== 'off') ? 'https' : 'http';
    $host = trim((string) ($_SERVER['HTTP_HOST'] ?? ''));
    return $host !== '' ? "{$scheme}://{$host}" : Env::get('APP_URL');
}

function notifyGoogleSheets(array $record): void
{
    $webhook = trim(Env::get('GOOGLE_SHEETS_WEBHOOK_URL'));
    if ($webhook === '') {
        return;
    }

    $ch = curl_init($webhook);
    if ($ch === false) {
        return;
    }

    curl_setopt_array($ch, [
        CURLOPT_POST => true,
        CURLOPT_RETURNTRANSFER => true,
        CURLOPT_FOLLOWLOCATION => true,
        CURLOPT_HTTPHEADER => ['Content-Type: application/json'],
        CURLOPT_POSTFIELDS => json_encode($record, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE),
        CURLOPT_TIMEOUT => 5,
        CURLOPT_CONNECTTIMEOUT => 3,
    ]);
    @curl_exec($ch);
    curl_close($ch);
}

$action = (string) ($_GET['action'] ?? '');

try {
    if ($action === 'tasks' && $_SERVER['REQUEST_METHOD'] === 'GET') {
        jsonResponse([
            'categories' => TasksCatalog::all(),
        ]);
    }

    if ($action === 'config' && $_SERVER['REQUEST_METHOD'] === 'GET') {
        $settings = loadSettings();
        $r2 = createR2Client();
        $drive = createDriveClient();
        $storageTarget = $r2->isConfigured()
            ? 'r2'
            : ($drive->isConfigured() ? 'gdrive' : 'local');

        jsonResponse([
            'active_batch' => $settings['active_batch'],
            'storage_target' => $storageTarget,
            'r2_configured' => $r2->isConfigured(),
            'r2_upload_mode' => $settings['r2_upload_mode'],
            'r2_bucket' => $r2->isConfigured() ? $r2->getBucket() : '',
            'chunk_size' => DEFAULT_CHUNK_SIZE,
        ]);
    }

    if ($action === 'settings' && $_SERVER['REQUEST_METHOD'] === 'GET') {
        requireAdminPin(true);
        $settings = loadSettings();
        $r2 = createR2Client();
        $drive = createDriveClient();

        jsonResponse([
            'active_batch' => $settings['active_batch'],
            'r2_upload_mode' => $settings['r2_upload_mode'],
            'updated_at' => $settings['updated_at'],
            'r2_configured' => $r2->isConfigured(),
            'r2_bucket' => $r2->getBucket(),
            'r2_endpoint' => $r2->getEndpoint(),
            'gdrive_configured' => $drive->isConfigured(),
            'storage_target' => $r2->isConfigured()
                ? 'r2'
                : ($drive->isConfigured() ? 'gdrive' : 'local'),
        ]);
    }

    if ($action === 'save_settings' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        requireAdminPin();
        $body = readJsonBody();
        $current = loadSettings();

        if (array_key_exists('active_batch', $body)) {
            $rawBatch = trim((string) $body['active_batch']);
            if ($rawBatch === '' || mb_strlen($rawBatch) > 64) {
                jsonResponse(['error' => 'Nama batch wajib diisi (maks 64 karakter, contoh: batch-02).'], 422);
            }
            $current['active_batch'] = sanitizeBatchName($rawBatch);
        }

        if (array_key_exists('r2_upload_mode', $body)) {
            $mode = strtolower(trim((string) $body['r2_upload_mode']));
            if (!in_array($mode, ['proxy', 'direct'], true)) {
                jsonResponse(['error' => 'Mode upload R2 harus "proxy" atau "direct".'], 422);
            }
            $current['r2_upload_mode'] = $mode;
        }

        saveSettings($current);
        $saved = loadSettings();

        jsonResponse([
            'ok' => true,
            'settings' => $saved,
        ]);
    }

    if ($action === 'check_duplicate' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        $body = readJsonBody();
        $workerId = normalizeWorkerId((string) ($body['worker_id'] ?? ''));
        $filename = trim((string) ($body['filename'] ?? ''));
        $totalBytes = (int) ($body['total_bytes'] ?? 0);
        $taskName = trim((string) ($body['task_name'] ?? ''));

        $existing = findDuplicateSubmission($workerId, $filename, $totalBytes, $taskName);
        jsonResponse([
            'duplicate' => $existing !== null,
            'existing' => $existing,
        ]);
    }

    if ($action === 'r2_session_status' && $_SERVER['REQUEST_METHOD'] === 'GET') {
        $sessionId = trim((string) ($_GET['upload_session_id'] ?? ''));
        if (!preg_match('/^[a-f0-9\-]{36}$/', $sessionId)) {
            jsonResponse(['error' => 'Invalid session ID.'], 422);
        }
        $sessionFile = SESSIONS_DIR . "/{$sessionId}.json";
        if (!is_file($sessionFile)) {
            jsonResponse(['expired' => true, 'parts' => []]);
        }
        $session = json_decode((string) file_get_contents($sessionFile), true);
        if (!is_array($session) || ($session['status'] ?? '') !== 'uploading') {
            jsonResponse(['expired' => true, 'parts' => []]);
        }
        $driver = (string) ($session['driver'] ?? '');
        if (!in_array($driver, ['r2_proxy', 'r2_direct'], true)) {
            jsonResponse(['expired' => true, 'parts' => []]);
        }

        $partsMap = is_array($session['uploaded_parts'] ?? null) ? $session['uploaded_parts'] : [];

        // Optionally verify live parts from R2 when configured
        $r2 = createR2Client();
        if ($r2->isConfigured() && !empty($session['r2_object_key']) && !empty($session['r2_upload_id'])) {
            try {
                $remoteParts = $r2->listParts((string) $session['r2_object_key'], (string) $session['r2_upload_id']);
                foreach ($remoteParts as $pNum => $etag) {
                    $partsMap[(string) $pNum] = $etag;
                }
            } catch (Throwable) {
                // Fall back to local session parts if ListParts isn't permitted by token
            }
        }

        $partsList = [];
        foreach ($partsMap as $pNum => $etag) {
            $partsList[] = [
                'part_number' => (int) $pNum,
                'etag' => (string) $etag,
            ];
        }
        usort($partsList, static fn(array $a, array $b): int => $a['part_number'] <=> $b['part_number']);

        jsonResponse([
            'expired' => false,
            'driver' => $driver,
            'chunk_size' => (int) ($session['chunk_size'] ?? DEFAULT_CHUNK_SIZE),
            'total_parts' => (int) ($session['total_parts'] ?? 0),
            'r2_object_key' => (string) ($session['r2_object_key'] ?? ''),
            'parts' => $partsList,
        ]);
    }

    if ($action === 'r2_presign_part' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        $body = readJsonBody();
        $sessionId = trim((string) ($body['upload_session_id'] ?? ''));

        if (!preg_match('/^[a-f0-9\-]{36}$/', $sessionId)) {
            jsonResponse(['error' => 'Invalid session ID.'], 422);
        }
        $sessionFile = SESSIONS_DIR . "/{$sessionId}.json";
        if (!is_file($sessionFile)) {
            jsonResponse(['error' => 'Upload session not found.'], 404);
        }
        $session = json_decode((string) file_get_contents($sessionFile), true);
        if (!is_array($session) || ($session['driver'] ?? '') !== 'r2_direct' || ($session['status'] ?? '') !== 'uploading') {
            jsonResponse(['error' => 'Upload session is not active for R2 direct upload.'], 422);
        }

        $r2 = createR2Client();
        if (!$r2->isConfigured()) {
            jsonResponse(['error' => 'Cloudflare R2 belum dikonfigurasi di server.'], 500);
        }

        $totalParts = (int) ($session['total_parts'] ?? 0);
        $objectKey = (string) $session['r2_object_key'];
        $uploadId = (string) $session['r2_upload_id'];

        // Batch mode: part_numbers: [1, 2, ..., 16] (max 32 per call)
        if (is_array($body['part_numbers'] ?? null) && count($body['part_numbers']) > 0) {
            $urls = [];
            $slice = array_slice($body['part_numbers'], 0, 32);
            foreach ($slice as $rawNum) {
                $pNum = (int) $rawNum;
                if ($pNum < 1 || $pNum > $totalParts) {
                    continue;
                }
                $urls[(string) $pNum] = $r2->presignUploadPartUrl($objectKey, $uploadId, $pNum, 900);
            }
            if (count($urls) === 0) {
                jsonResponse(['error' => 'No valid part numbers provided.'], 422);
            }
            jsonResponse(['urls' => $urls]);
        }

        $partNumber = (int) ($body['part_number'] ?? 0);
        if ($partNumber < 1 || $partNumber > $totalParts) {
            jsonResponse(['error' => 'Part number out of range.'], 422);
        }

        $url = $r2->presignUploadPartUrl($objectKey, $uploadId, $partNumber, 900);
        jsonResponse([
            'part_number' => $partNumber,
            'url' => $url,
        ]);
    }

    if ($action === 'queue_acquire' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        $body = readJsonBody();
        $sessionId = trim((string) ($body['upload_session_id'] ?? ''));
        if (!preg_match('/^[a-f0-9\-]{36}$/', $sessionId)) {
            jsonResponse(['error' => 'Invalid session ID.'], 422);
        }
        $slot = queueAcquireSlot($sessionId);
        jsonResponse($slot);
    }

    if ($action === 'queue_release' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        $body = readJsonBody();
        $sessionId = trim((string) ($body['upload_session_id'] ?? ''));
        if (preg_match('/^[a-f0-9\-]{36}$/', $sessionId)) {
            queueReleaseSlot($sessionId);
        }
        jsonResponse(['ok' => true]);
    }

    if ($action === 'init' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        $body = readJsonBody();

        $rawWorkerId = trim((string) ($body['worker_id'] ?? $body['custom_id'] ?? ''));
        $workerId = '';
        if ($rawWorkerId !== '') {
            if (preg_match('/^([A-Za-z]+)[\s\-_]*(\d+)$/', $rawWorkerId, $idParts)) {
                $workerId = strtoupper($idParts[1]) . '-' . str_pad((string) ((int) $idParts[2]), 3, '0', STR_PAD_LEFT);
            } else {
                $workerId = normalizeWorkerId($rawWorkerId);
            }
            if (!preg_match('/^[A-Z0-9][A-Z0-9\-_]{0,63}$/', $workerId)) {
                jsonResponse(['error' => 'Format Worker ID tidak valid (contoh: KK-021).'], 422);
            }
        }

        $fullName = trim((string) ($body['full_name'] ?? ''));
        $recordLocation = trim((string) ($body['record_location'] ?? ''));
        $city = trim((string) ($body['city'] ?? ''));
        $deviceModel = trim((string) ($body['device_model'] ?? ''));
        $workingBusiness = strtolower(trim((string) ($body['working_business'] ?? 'no')));
        if (!in_array($workingBusiness, ['yes', 'no'], true)) {
            $workingBusiness = 'no';
        }
        $utcOffset = trim((string) ($body['utc_offset'] ?? '+08:00'));
        $sessionStartLocal = trim((string) ($body['session_start_local'] ?? ''));
        $taskName = trim((string) ($body['task_name'] ?? ''));
        $durationText = trim((string) ($body['duration_text'] ?? ''));
        $durationSeconds = (int) ($body['duration_seconds'] ?? 0);
        $videoWidth = max(0, (int) ($body['video_width'] ?? 0));
        $videoHeight = max(0, (int) ($body['video_height'] ?? 0));
        $videoFps = round(max(0.0, min(240.0, (float) ($body['video_fps'] ?? 0))), 2);
        $hasAudio = array_key_exists('has_audio', $body) && $body['has_audio'] !== null
            ? (bool) $body['has_audio']
            : null;
        $isHdr = (bool) ($body['is_hdr'] ?? false);
        $hdrFormat = mb_substr(trim((string) ($body['hdr_format'] ?? '')), 0, 64);
        $videoCodec = mb_substr(trim((string) ($body['video_codec'] ?? '')), 0, 64);
        $recordedAtSource = mb_substr(trim((string) ($body['recorded_at_source'] ?? '')), 0, 32);
        $filename = trim((string) ($body['filename'] ?? 'video.mp4'));
        $contentType = trim((string) ($body['content_type'] ?? 'video/mp4'));
        $totalBytes = (int) ($body['total_bytes'] ?? 0);

        if ($fullName === '' || mb_strlen($fullName) > 120) {
            jsonResponse(['error' => 'Nama lengkap wajib diisi (maks 120 karakter).'], 422);
        }
        if ($recordLocation === '' || mb_strlen($recordLocation) > 150) {
            jsonResponse(['error' => 'Lokasi / tempat rekaman wajib diisi (maks 150 karakter).'], 422);
        }
        if ($city === '' || mb_strlen($city) > 100) {
            jsonResponse(['error' => 'Kota tempat rekaman wajib diisi (maks 100 karakter).'], 422);
        }
        if ($deviceModel === '' || mb_strlen($deviceModel) > 100) {
            jsonResponse(['error' => 'Merk & tipe HP wajib diisi (maks 100 karakter).'], 422);
        }
        if (!TasksCatalog::isValidTask($taskName)) {
            jsonResponse(['error' => 'Aktivitas/Task tidak valid. Pilih dari daftar.'], 422);
        }
        if ($totalBytes <= 0 || $totalBytes > 10 * 1024 * 1024 * 1024) {
            jsonResponse(['error' => 'Ukuran file tidak valid (maks 10 GB).'], 422);
        }

        $chunkSize = DEFAULT_CHUNK_SIZE;
        $totalParts = (int) ceil($totalBytes / $chunkSize);

        $ext = strtolower(pathinfo($filename, PATHINFO_EXTENSION));
        if (!in_array($ext, ['mp4', 'mov', 'webm', 'mkv', 'avi', 'm4v', '3gp'], true)) {
            $ext = 'mp4';
        }
        if (!str_starts_with($contentType, 'video/')) {
            $contentType = 'video/mp4';
        }

        $settings = loadSettings();
        $activeBatch = $settings['active_batch'];
        $safeOriginalFilename = sanitizeOriginalFilename($filename, $ext);
        $dateFolder = gmdate('Y-m-d');
        $taskSlug = slugify($taskName, 'task');
        $nameSlug = slugify($fullName, 'contributor');
        $sessionId = generateUuidV4();
        $shortId = substr(str_replace('-', '', $sessionId), 0, 8);
        $cleanFilename = "{$nameSlug}_{$shortId}.{$ext}";
        $taskCategory = TasksCatalog::findCategory($taskName) ?? 'General';

        $r2 = createR2Client();
        $drive = createDriveClient();
        ensureDir(SESSIONS_DIR);

        if ($r2->isConfigured()) {
            if ($workerId === '') {
                jsonResponse(['error' => 'Worker ID wajib diisi untuk upload ke Cloudflare R2 (contoh: KK-021).'], 422);
            }

            // Structure required by 1618: batch / person / activity / original_filename
            $r2ObjectKey = "{$activeBatch}/{$workerId}/{$taskName}/{$safeOriginalFilename}";
            $r2Driver = $settings['r2_upload_mode'] === 'direct' ? 'r2_direct' : 'r2_proxy';
            $chunkSize = resolveChunkSize($r2Driver);
            $totalParts = (int) ceil($totalBytes / $chunkSize);

            $uploadId = $r2->createMultipartUpload($r2ObjectKey, $contentType, [
                'batch' => $activeBatch,
                'worker-id' => $workerId,
                'activity' => $taskName,
                'task-category' => $taskCategory,
                'device-model' => $deviceModel,
                'city' => $city,
                'duration-seconds' => (string) max(0, $durationSeconds),
                'resolution' => ($videoWidth > 0 && $videoHeight > 0) ? "{$videoWidth}x{$videoHeight}" : '',
                'fps' => $videoFps > 0 ? (string) $videoFps : '',
                'has-audio' => $hasAudio === null ? 'unknown' : ($hasAudio ? 'yes' : 'no'),
                'is-hdr' => $isHdr ? 'yes' : 'no',
                'codec' => $videoCodec,
            ]);

            $session = [
                'id' => $sessionId,
                'driver' => $r2Driver,
                'status' => 'uploading',
                'created_at' => gmdate('c'),
                'batch' => $activeBatch,
                'worker_id' => $workerId,
                'custom_id' => $workerId,
                'full_name' => $fullName,
                'record_location' => $recordLocation,
                'city' => $city,
                'device_model' => $deviceModel,
                'working_business' => $workingBusiness,
                'utc_offset' => $utcOffset,
                'session_start_local' => $sessionStartLocal,
                'recorded_at_source' => $recordedAtSource,
                'task_category' => $taskCategory,
                'task_name' => $taskName,
                'duration_seconds' => max(0, $durationSeconds),
                'duration_text' => $durationText !== '' ? $durationText : formatDuration(max(0, $durationSeconds)),
                'video_width' => $videoWidth,
                'video_height' => $videoHeight,
                'video_fps' => $videoFps,
                'has_audio' => $hasAudio,
                'is_hdr' => $isHdr,
                'hdr_format' => $hdrFormat,
                'video_codec' => $videoCodec,
                'original_filename' => $safeOriginalFilename,
                'drive_filename' => $safeOriginalFilename,
                'r2_bucket' => $r2->getBucket(),
                'r2_object_key' => $r2ObjectKey,
                'r2_upload_id' => $uploadId,
                'uploaded_parts' => [],
                'content_type' => $contentType,
                'total_bytes' => $totalBytes,
                'chunk_size' => $chunkSize,
                'total_parts' => $totalParts,
            ];

            file_put_contents(
                SESSIONS_DIR . "/{$sessionId}.json",
                json_encode($session, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE),
                LOCK_EX
            );

            jsonResponse([
                'upload_session_id' => $sessionId,
                'driver' => $r2Driver,
                'chunk_size' => $chunkSize,
                'total_parts' => $totalParts,
                'batch' => $activeBatch,
                'worker_id' => $workerId,
                'r2_bucket' => $r2->getBucket(),
                'r2_object_key' => $r2ObjectKey,
            ]);
        }

        if ($drive->isConfigured()) {
            $rootId = $drive->getRootFolderId() !== '' ? $drive->getRootFolderId() : null;
            $categoryFolderId = $drive->ensureFolder($taskCategory, $rootId);
            $taskFolderId = $drive->ensureFolder($taskName, $categoryFolderId);

            $resumableUri = $drive->createResumableUpload(
                $cleanFilename,
                $contentType,
                $totalBytes,
                $taskFolderId,
                detectBrowserOrigin()
            );

            $session = [
                'id' => $sessionId,
                'driver' => 'gdrive_resumable',
                'status' => 'uploading',
                'created_at' => gmdate('c'),
                'batch' => $activeBatch,
                'worker_id' => $workerId,
                'custom_id' => $workerId,
                'full_name' => $fullName,
                'record_location' => $recordLocation,
                'city' => $city,
                'device_model' => $deviceModel,
                'working_business' => $workingBusiness,
                'utc_offset' => $utcOffset,
                'session_start_local' => $sessionStartLocal,
                'recorded_at_source' => $recordedAtSource,
                'task_category' => $taskCategory,
                'task_name' => $taskName,
                'duration_seconds' => max(0, $durationSeconds),
                'duration_text' => $durationText !== '' ? $durationText : formatDuration(max(0, $durationSeconds)),
                'video_width' => $videoWidth,
                'video_height' => $videoHeight,
                'video_fps' => $videoFps,
                'has_audio' => $hasAudio,
                'is_hdr' => $isHdr,
                'hdr_format' => $hdrFormat,
                'video_codec' => $videoCodec,
                'original_filename' => $safeOriginalFilename,
                'drive_filename' => $cleanFilename,
                'drive_folder_path' => "{$taskCategory}/{$taskName}",
                'content_type' => $contentType,
                'total_bytes' => $totalBytes,
                'chunk_size' => $chunkSize,
                'total_parts' => $totalParts,
            ];

            file_put_contents(
                SESSIONS_DIR . "/{$sessionId}.json",
                json_encode($session, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE),
                LOCK_EX
            );

            jsonResponse([
                'upload_session_id' => $sessionId,
                'driver' => 'gdrive_resumable',
                'resumable_uri' => $resumableUri,
                'chunk_size' => $chunkSize,
                'total_parts' => $totalParts,
                'batch' => $activeBatch,
                'worker_id' => $workerId,
                'drive_filename' => $cleanFilename,
            ]);
        }

        // Local fallback when neither R2 nor Google Drive credentials are configured
        $chunkSize = resolveChunkSize('server_chunks');
        $totalParts = (int) ceil($totalBytes / $chunkSize);
        $localWorkerSegment = $workerId !== '' ? $workerId : $nameSlug;
        $objectKey = "{$activeBatch}/{$localWorkerSegment}/{$taskSlug}/{$safeOriginalFilename}";
        $session = [
            'id' => $sessionId,
            'driver' => 'server_chunks',
            'status' => 'uploading',
            'created_at' => gmdate('c'),
            'batch' => $activeBatch,
            'worker_id' => $workerId,
            'custom_id' => $workerId,
            'full_name' => $fullName,
            'record_location' => $recordLocation,
            'city' => $city,
            'device_model' => $deviceModel,
            'working_business' => $workingBusiness,
            'utc_offset' => $utcOffset,
            'session_start_local' => $sessionStartLocal,
            'recorded_at_source' => $recordedAtSource,
            'task_category' => $taskCategory,
            'task_name' => $taskName,
            'duration_seconds' => max(0, $durationSeconds),
            'duration_text' => $durationText !== '' ? $durationText : formatDuration(max(0, $durationSeconds)),
            'video_width' => $videoWidth,
            'video_height' => $videoHeight,
            'video_fps' => $videoFps,
            'has_audio' => $hasAudio,
            'is_hdr' => $isHdr,
            'hdr_format' => $hdrFormat,
            'video_codec' => $videoCodec,
            'original_filename' => $safeOriginalFilename,
            'drive_filename' => $safeOriginalFilename,
            'object_key' => $objectKey,
            'content_type' => $contentType,
            'total_bytes' => $totalBytes,
            'chunk_size' => $chunkSize,
            'total_parts' => $totalParts,
        ];

        file_put_contents(
            SESSIONS_DIR . "/{$sessionId}.json",
            json_encode($session, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE),
            LOCK_EX
        );

        jsonResponse([
            'upload_session_id' => $sessionId,
            'driver' => 'server_chunks',
            'chunk_size' => $chunkSize,
            'total_parts' => $totalParts,
            'batch' => $activeBatch,
            'worker_id' => $workerId,
        ]);
    }

    if ($action === 'upload_part' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        @set_time_limit(300);

        $sessionId = trim((string) ($_POST['upload_session_id'] ?? ''));
        $partNumber = (int) ($_POST['part_number'] ?? 0);

        if (!preg_match('/^[a-f0-9\-]{36}$/', $sessionId)) {
            jsonResponse(['error' => 'Invalid session ID.'], 422);
        }
        $sessionFile = SESSIONS_DIR . "/{$sessionId}.json";
        if (!is_file($sessionFile)) {
            jsonResponse(['error' => 'Upload session not found.'], 404);
        }

        $session = json_decode((string) file_get_contents($sessionFile), true);
        $driver = is_array($session) ? (string) ($session['driver'] ?? '') : '';
        if (!is_array($session) || !in_array($driver, ['r2_proxy', 'server_chunks'], true) || ($session['status'] ?? '') !== 'uploading') {
            jsonResponse(['error' => 'Upload session is not active for chunk upload.'], 422);
        }
        if ($partNumber < 1 || $partNumber > (int) $session['total_parts']) {
            jsonResponse(['error' => 'Part number out of range.'], 422);
        }
        if (!isset($_FILES['chunk'])) {
            jsonResponse(['error' => 'Data chunk tidak diterima (cek batas post_max_size di server).'], 422);
        }
        if ($_FILES['chunk']['error'] !== UPLOAD_ERR_OK) {
            jsonResponse(['error' => uploadErrorMessage((int) $_FILES['chunk']['error'])], 422);
        }

        // Refresh queue slot heartbeat so active uploaders stay prioritized
        queueTouchSlot($sessionId);

        if ($driver === 'r2_proxy') {
            $r2 = createR2Client();
            if (!$r2->isConfigured()) {
                jsonResponse(['error' => 'Cloudflare R2 belum dikonfigurasi di server.'], 500);
            }

            $etag = $r2->uploadPartFromFile(
                (string) $session['r2_object_key'],
                (string) $session['r2_upload_id'],
                $partNumber,
                (string) $_FILES['chunk']['tmp_name']
            );

            updateSessionFileLocked($sessionFile, static function (array $s) use ($partNumber, $etag): array {
                if (!isset($s['uploaded_parts']) || !is_array($s['uploaded_parts'])) {
                    $s['uploaded_parts'] = [];
                }
                $s['uploaded_parts'][(string) $partNumber] = $etag;
                return $s;
            });

            jsonResponse([
                'part_number' => $partNumber,
                'etag' => $etag,
            ]);
        }

        $chunkDir = LOCAL_STORAGE_DIR . "/chunks/{$sessionId}";
        ensureDir($chunkDir);
        $target = "{$chunkDir}/part_{$partNumber}.part";
        if (!move_uploaded_file($_FILES['chunk']['tmp_name'], $target)) {
            jsonResponse(['error' => 'Cannot save uploaded chunk.'], 500);
        }

        jsonResponse(['part_number' => $partNumber]);
    }

    if ($action === 'complete' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        @set_time_limit(300);
        $body = readJsonBody();
        $sessionId = trim((string) ($body['upload_session_id'] ?? ''));
        $driveFileId = trim((string) ($body['drive_file_id'] ?? ''));
        $driveWebViewLink = trim((string) ($body['drive_web_view_link'] ?? ''));
        $clientParts = is_array($body['parts'] ?? null) ? $body['parts'] : [];

        if (!preg_match('/^[a-f0-9\-]{36}$/', $sessionId)) {
            jsonResponse(['error' => 'Invalid session ID.'], 422);
        }
        $sessionFile = SESSIONS_DIR . "/{$sessionId}.json";
        if (!is_file($sessionFile)) {
            jsonResponse(['error' => 'Upload session not found.'], 404);
        }

        $session = json_decode((string) file_get_contents($sessionFile), true);
        if (!is_array($session) || ($session['status'] ?? '') !== 'uploading') {
            jsonResponse(['error' => 'Upload session already completed or inactive.'], 422);
        }

        $driver = (string) ($session['driver'] ?? '');
        $r2Etag = '';
        $r2Bucket = (string) ($session['r2_bucket'] ?? '');
        $r2Key = (string) ($session['r2_object_key'] ?? '');

        if ($driver === 'r2_proxy' || $driver === 'r2_direct') {
            $r2 = createR2Client();
            if (!$r2->isConfigured()) {
                jsonResponse(['error' => 'Cloudflare R2 belum dikonfigurasi di server.'], 500);
            }

            $partsMap = [];
            if (is_array($session['uploaded_parts'] ?? null)) {
                foreach ($session['uploaded_parts'] as $pNum => $etag) {
                    $num = (int) $pNum;
                    if ($num >= 1 && trim((string) $etag) !== '') {
                        $partsMap[$num] = trim((string) $etag);
                    }
                }
            }
            foreach ($clientParts as $cp) {
                if (!is_array($cp)) {
                    continue;
                }
                $num = (int) ($cp['part_number'] ?? 0);
                $etag = trim((string) ($cp['etag'] ?? ''));
                if ($num >= 1 && $etag !== '') {
                    $partsMap[$num] = $etag;
                }
            }

            $totalParts = (int) ($session['total_parts'] ?? 0);
            for ($i = 1; $i <= $totalParts; $i++) {
                if (!isset($partsMap[$i])) {
                    jsonResponse(['error' => "Bagian upload part {$i} dari {$totalParts} belum lengkap. Silakan coba Lanjutkan Upload."], 422);
                }
            }

            $completed = $r2->completeMultipartUpload(
                $r2Key,
                (string) $session['r2_upload_id'],
                $partsMap
            );
            $r2Etag = $completed['etag'];
        } elseif ($driver === 'gdrive_resumable') {
            if ($driveFileId === '') {
                jsonResponse(['error' => 'Missing Google Drive file ID.'], 422);
            }
            if ($driveWebViewLink === '') {
                $driveWebViewLink = "https://drive.google.com/file/d/{$driveFileId}/view";
            }
        } else {
            $chunkDir = LOCAL_STORAGE_DIR . "/chunks/{$sessionId}";
            $destPath = LOCAL_STORAGE_DIR . '/' . $session['object_key'];
            ensureDir(dirname($destPath));

            $out = fopen($destPath, 'wb');
            if ($out === false) {
                jsonResponse(['error' => 'Cannot create destination file.'], 500);
            }

            for ($i = 1; $i <= (int) $session['total_parts']; $i++) {
                $partPath = "{$chunkDir}/part_{$i}.part";
                if (!is_file($partPath)) {
                    fclose($out);
                    jsonResponse(['error' => "Missing chunk part {$i}."], 422);
                }
                $in = fopen($partPath, 'rb');
                if ($in !== false) {
                    stream_copy_to_stream($in, $out);
                    fclose($in);
                }
                @unlink($partPath);
            }
            fclose($out);
            @rmdir($chunkDir);
        }

        $session['status'] = 'completed';
        $session['completed_at'] = gmdate('c');
        $session['drive_file_id'] = $driveFileId;
        $session['drive_url'] = $driveWebViewLink;
        $session['r2_etag'] = $r2Etag;
        file_put_contents($sessionFile, json_encode($session, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE), LOCK_EX);

        $workerId = (string) ($session['worker_id'] ?? $session['custom_id'] ?? '');
        $batch = (string) ($session['batch'] ?? FALLBACK_DEFAULT_BATCH);
        $recordUrl = $driveWebViewLink;
        if ($recordUrl === '') {
            if ($driver === 'r2_proxy' || $driver === 'r2_direct') {
                $recordUrl = "r2://{$r2Bucket}/{$r2Key}";
            } else {
                $recordUrl = 'storage/' . ltrim((string) ($session['object_key'] ?? ''), '/');
            }
        }

        $record = [
            'id' => $session['id'],
            'created_at' => $session['completed_at'],
            'batch' => $batch,
            'custom_id' => $workerId,
            'worker_id' => $workerId,
            'full_name' => $session['full_name'],
            'record_location' => $session['record_location'] ?? '',
            'city' => $session['city'] ?? '',
            'device_model' => $session['device_model'] ?? '',
            'working_business' => $session['working_business'] ?? 'no',
            'utc_offset' => $session['utc_offset'] ?? '+08:00',
            'session_start_local' => $session['session_start_local'] ?? '',
            'recorded_at_source' => $session['recorded_at_source'] ?? '',
            'task_category' => $session['task_category'],
            'task_name' => $session['task_name'],
            'duration_seconds' => $session['duration_seconds'],
            'duration_text' => $session['duration_text'],
            'video_width' => (int) ($session['video_width'] ?? 0),
            'video_height' => (int) ($session['video_height'] ?? 0),
            'video_fps' => (float) ($session['video_fps'] ?? 0),
            'has_audio' => array_key_exists('has_audio', $session) ? $session['has_audio'] : null,
            'is_hdr' => (bool) ($session['is_hdr'] ?? false),
            'hdr_format' => (string) ($session['hdr_format'] ?? ''),
            'video_codec' => (string) ($session['video_codec'] ?? ''),
            'total_bytes' => $session['total_bytes'],
            'original_filename' => $session['original_filename'],
            'drive_filename' => $session['drive_filename'] ?? $session['original_filename'],
            'drive_file_id' => $driveFileId,
            'drive_url' => $recordUrl,
            'r2_bucket' => $r2Bucket,
            'r2_key' => $r2Key,
            'r2_etag' => $r2Etag,
            'driver' => $driver,
        ];

        ensureDir(DATA_DIR);
        file_put_contents(
            SUBMISSIONS_FILE,
            json_encode($record, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE) . "\n",
            FILE_APPEND | LOCK_EX
        );

        notifyGoogleSheets($record);
        queueReleaseSlot($sessionId);

        jsonResponse([
            'ok' => true,
            'submission' => $record,
        ]);
    }

    if ($action === 'abort' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        $body = readJsonBody();
        $sessionId = trim((string) ($body['upload_session_id'] ?? ''));

        if (preg_match('/^[a-f0-9\-]{36}$/', $sessionId)) {
            queueReleaseSlot($sessionId);
            $sessionFile = SESSIONS_DIR . "/{$sessionId}.json";
            if (is_file($sessionFile)) {
                $session = json_decode((string) file_get_contents($sessionFile), true);
                if (is_array($session) && ($session['status'] ?? '') === 'uploading') {
                    $driver = (string) ($session['driver'] ?? '');
                    if (($driver === 'r2_proxy' || $driver === 'r2_direct') && !empty($session['r2_object_key']) && !empty($session['r2_upload_id'])) {
                        $r2 = createR2Client();
                        if ($r2->isConfigured()) {
                            $r2->abortMultipartUpload((string) $session['r2_object_key'], (string) $session['r2_upload_id']);
                        }
                    }
                    $session['status'] = 'aborted';
                    file_put_contents($sessionFile, json_encode($session, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE), LOCK_EX);
                }
            }
        }

        jsonResponse(['ok' => true]);
    }

    if ($action === 'submissions' && $_SERVER['REQUEST_METHOD'] === 'GET') {
        $adminPin = Env::get('ADMIN_PIN', '123123');
        $providedPin = (string) ($_SERVER['HTTP_X_ADMIN_PIN'] ?? $_GET['pin'] ?? '');
        if ($adminPin === '' || !hash_equals($adminPin, $providedPin)) {
            jsonResponse(['error' => 'PIN admin salah.'], 401);
        }

        $items = [];
        if (is_file(SUBMISSIONS_FILE)) {
            $lines = file(SUBMISSIONS_FILE, FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) ?: [];
            foreach (array_reverse($lines) as $line) {
                $row = json_decode($line, true);
                if (is_array($row)) {
                    $row['preview_url'] = $row['drive_url'] ?? ('storage/' . ltrim((string) ($row['object_key'] ?? ''), '/'));
                    $items[] = $row;
                }
            }
        }

        jsonResponse(['submissions' => $items]);
    }

    if ($action === 'update_admin_meta' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        $adminPin = Env::get('ADMIN_PIN', '123123');
        $providedPin = (string) ($_SERVER['HTTP_X_ADMIN_PIN'] ?? '');
        if ($adminPin === '' || !hash_equals($adminPin, $providedPin)) {
            jsonResponse(['error' => 'PIN admin salah.'], 401);
        }

        $body = readJsonBody();
        $targetId = trim((string) ($body['id'] ?? ''));
        if (!preg_match('/^[a-f0-9\-]{36}$/', $targetId)) {
            jsonResponse(['error' => 'ID rekaman tidak valid.'], 422);
        }

        if (!is_file(SUBMISSIONS_FILE)) {
            jsonResponse(['error' => 'Data rekaman tidak ditemukan.'], 404);
        }

        $lines = file(SUBMISSIONS_FILE, FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) ?: [];
        $updatedLines = [];
        $updatedRow = null;

        foreach ($lines as $line) {
            $row = json_decode($line, true);
            if (!is_array($row)) {
                continue;
            }
            if (($row['id'] ?? '') === $targetId) {
                if (array_key_exists('custom_id', $body)) {
                    $row['custom_id'] = mb_substr(trim((string) $body['custom_id']), 0, 64);
                }
                if (array_key_exists('is_done', $body)) {
                    $row['is_done'] = (bool) $body['is_done'];
                }
                $updatedRow = $row;
                $updatedLines[] = json_encode($row, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
            } else {
                $updatedLines[] = $line;
            }
        }

        if ($updatedRow === null) {
            jsonResponse(['error' => 'Rekaman tidak ditemukan.'], 404);
        }

        file_put_contents(SUBMISSIONS_FILE, implode("\n", $updatedLines) . "\n", LOCK_EX);

        jsonResponse([
            'ok' => true,
            'submission' => $updatedRow,
        ]);
    }

    if ($action === 'create_manual' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        $adminPin = Env::get('ADMIN_PIN', '123123');
        $providedPin = (string) ($_SERVER['HTTP_X_ADMIN_PIN'] ?? '');
        if ($adminPin === '' || !hash_equals($adminPin, $providedPin)) {
            jsonResponse(['error' => 'PIN admin salah.'], 401);
        }

        $body = readJsonBody();
        $customId = mb_substr(trim((string) ($body['custom_id'] ?? '')), 0, 64);
        $fullName = trim((string) ($body['full_name'] ?? ''));
        $taskName = trim((string) ($body['task_name'] ?? ''));
        $durationText = mb_substr(trim((string) ($body['duration_text'] ?? '')), 0, 20);
        $videoUrl = trim((string) ($body['video_url'] ?? ''));

        if ($fullName === '' || mb_strlen($fullName) > 120) {
            jsonResponse(['error' => 'Nama kontributor wajib diisi.'], 422);
        }
        if ($taskName === '' || mb_strlen($taskName) > 160) {
            jsonResponse(['error' => 'Aktivitas / Task wajib dipilih.'], 422);
        }
        if ($videoUrl !== '' && !preg_match('#^https?://#i', $videoUrl)) {
            jsonResponse(['error' => 'Link video harus diawali http:// atau https://.'], 422);
        }

        $durationSeconds = 0;
        if ($durationText !== '' && preg_match('/^(?:(\d+):)?(\d{1,2}):(\d{2})$/', $durationText, $m)) {
            $durationSeconds = ((int) ($m[1] !== '' ? $m[1] : 0)) * 3600 + ((int) $m[2]) * 60 + ((int) $m[3]);
        }

        $taskCategory = TasksCatalog::findCategory($taskName) ?? 'Manual';
        $record = [
            'id' => generateUuidV4(),
            'created_at' => gmdate('c'),
            'custom_id' => $customId,
            'is_done' => false,
            'full_name' => $fullName,
            'record_location' => '',
            'city' => '',
            'device_model' => '',
            'working_business' => '',
            'task_category' => $taskCategory,
            'task_name' => $taskName,
            'duration_seconds' => $durationSeconds,
            'duration_text' => $durationText,
            'total_bytes' => 0,
            'original_filename' => '',
            'drive_filename' => '',
            'drive_file_id' => '',
            'drive_url' => $videoUrl,
            'driver' => 'manual',
        ];

        ensureDir(DATA_DIR);
        file_put_contents(
            SUBMISSIONS_FILE,
            json_encode($record, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE) . "\n",
            FILE_APPEND | LOCK_EX
        );

        $record['preview_url'] = $videoUrl;

        jsonResponse([
            'ok' => true,
            'submission' => $record,
        ]);
    }

    if ($action === 'delete' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        $adminPin = Env::get('ADMIN_PIN', '123123');
        $providedPin = (string) ($_SERVER['HTTP_X_ADMIN_PIN'] ?? '');
        if ($adminPin === '' || !hash_equals($adminPin, $providedPin)) {
            jsonResponse(['error' => 'PIN admin salah.'], 401);
        }

        $body = readJsonBody();
        $targetId = trim((string) ($body['id'] ?? ''));
        if (!preg_match('/^[a-f0-9\-]{36}$/', $targetId)) {
            jsonResponse(['error' => 'ID rekaman tidak valid.'], 422);
        }

        if (!is_file(SUBMISSIONS_FILE)) {
            jsonResponse(['error' => 'Data rekaman tidak ditemukan.'], 404);
        }

        $lines = file(SUBMISSIONS_FILE, FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) ?: [];
        $remaining = [];
        $found = null;

        foreach ($lines as $line) {
            $row = json_decode($line, true);
            if (!is_array($row)) {
                continue;
            }
            if (($row['id'] ?? '') === $targetId) {
                $found = $row;
                continue;
            }
            $remaining[] = $line;
        }

        if ($found === null) {
            jsonResponse(['error' => 'Rekaman tidak ditemukan.'], 404);
        }

        $foundDriver = (string) ($found['driver'] ?? '');
        if (($foundDriver === 'r2_proxy' || $foundDriver === 'r2_direct') && !empty($found['r2_key'])) {
            $r2 = createR2Client();
            if ($r2->isConfigured()) {
                $r2->deleteObject((string) $found['r2_key']);
            }
        } elseif ($foundDriver === 'gdrive_resumable' && !empty($found['drive_file_id'])) {
            $drive = createDriveClient();
            if ($drive->isConfigured()) {
                $drive->deleteFile((string) $found['drive_file_id']);
            }
        } elseif (!empty($found['object_key'])) {
            $localFile = LOCAL_STORAGE_DIR . '/' . ltrim((string) $found['object_key'], '/');
            if (is_file($localFile)) {
                @unlink($localFile);
            }
        }

        $newContent = count($remaining) > 0 ? implode("\n", $remaining) . "\n" : '';
        file_put_contents(SUBMISSIONS_FILE, $newContent, LOCK_EX);

        $sessionFile = SESSIONS_DIR . "/{$targetId}.json";
        if (is_file($sessionFile)) {
            @unlink($sessionFile);
        }

        jsonResponse([
            'ok' => true,
            'deleted_id' => $targetId,
        ]);
    }

    if ($action === 'workers' && $_SERVER['REQUEST_METHOD'] === 'GET') {
        requireAdminPin(true);
        $workers = loadWorkersSynced();
        jsonResponse(['workers' => $workers]);
    }

    if ($action === 'save_worker' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        requireAdminPin();
        $body = readJsonBody();
        $workerId = normalizeWorkerId((string) ($body['worker_id'] ?? ''));
        if ($workerId === '' || mb_strlen($workerId) > 64) {
            jsonResponse(['error' => 'Worker ID wajib diisi (maks 64 karakter).'], 422);
        }

        // Ensure synced first so existing submission-derived fields are present
        loadWorkersSynced();
        $workers = loadRawWorkers();
        $existing = $workers[$workerId] ?? [
            'worker_id' => $workerId,
            'full_name' => '',
            'signing_link' => '',
            'is_signed' => false,
            'signed_at' => null,
            'signed_pdf_filename' => '',
            'signed_pdf_file' => '',
            'notes' => '',
            'updated_at' => gmdate('c'),
        ];

        if (array_key_exists('full_name', $body)) {
            $existing['full_name'] = mb_substr(trim((string) $body['full_name']), 0, 120);
        }
        if (array_key_exists('signing_link', $body)) {
            $link = trim((string) $body['signing_link']);
            if ($link !== '' && !preg_match('#^https?://#i', $link)) {
                jsonResponse(['error' => 'Signing link harus diawali http:// atau https://.'], 422);
            }
            $existing['signing_link'] = mb_substr($link, 0, 2000);
        }
        if (array_key_exists('is_signed', $body)) {
            $isSigned = (bool) $body['is_signed'];
            $existing['is_signed'] = $isSigned;
            if ($isSigned && empty($existing['signed_at'])) {
                $existing['signed_at'] = gmdate('c');
            } elseif (!$isSigned) {
                $existing['signed_at'] = null;
            }
        }
        if (array_key_exists('notes', $body)) {
            $existing['notes'] = mb_substr(trim((string) $body['notes']), 0, 500);
        }

        $existing['worker_id'] = $workerId;
        $existing['updated_at'] = gmdate('c');
        $workers[$workerId] = $existing;
        saveRawWorkers($workers);

        $synced = loadWorkersSynced();
        $saved = null;
        foreach ($synced as $item) {
            if ($item['worker_id'] === $workerId) {
                $saved = $item;
                break;
            }
        }

        jsonResponse([
            'ok' => true,
            'worker' => $saved,
        ]);
    }

    if ($action === 'bulk_import_workers' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        requireAdminPin();
        $body = readJsonBody();
        $items = is_array($body['items'] ?? null) ? $body['items'] : [];
        $rawText = (string) ($body['raw_text'] ?? '');

        if (count($items) === 0 && trim($rawText) !== '') {
            // Parse flexible format: "kk2: https://..." or "kk3:\nhttps://..."
            if (preg_match_all('/([A-Za-z]{1,10}[\s\-_]*\d{1,5})\s*[:=]\s*(https?:\/\/\S+)/i', $rawText, $matches, PREG_SET_ORDER)) {
                foreach ($matches as $m) {
                    $items[] = [
                        'worker_id' => $m[1],
                        'signing_link' => $m[2],
                    ];
                }
            }
        }

        if (count($items) === 0) {
            jsonResponse(['error' => 'Tidak ada pasangan Worker ID & URL yang valid ditemukan.'], 422);
        }

        loadWorkersSynced();
        $workers = loadRawWorkers();
        $imported = 0;

        foreach ($items as $item) {
            if (!is_array($item)) {
                continue;
            }
            $rawId = trim((string) ($item['worker_id'] ?? ''));
            if ($rawId === '') {
                continue;
            }
            if (preg_match('/^([A-Za-z]+)[\s\-_]*(\d+)$/', $rawId, $idParts)) {
                $prefix = strtoupper($idParts[1]);
                $num = (int) $idParts[2];
                $workerId = $prefix . '-' . str_pad((string) $num, 3, '0', STR_PAD_LEFT);
            } else {
                $workerId = normalizeWorkerId($rawId);
            }

            $link = trim((string) ($item['signing_link'] ?? ''));
            if ($link !== '' && !preg_match('#^https?://#i', $link)) {
                continue;
            }

            $existing = $workers[$workerId] ?? [
                'worker_id' => $workerId,
                'full_name' => '',
                'signing_link' => '',
                'is_signed' => false,
                'signed_at' => null,
                'signed_pdf_filename' => '',
                'signed_pdf_file' => '',
                'notes' => '',
                'updated_at' => gmdate('c'),
            ];

            if ($link !== '') {
                $existing['signing_link'] = mb_substr($link, 0, 2000);
            }
            if (array_key_exists('is_signed', $item)) {
                $isSigned = (bool) $item['is_signed'];
                $existing['is_signed'] = $isSigned;
                if ($isSigned && empty($existing['signed_at'])) {
                    $existing['signed_at'] = gmdate('c');
                }
            }
            $existing['worker_id'] = $workerId;
            $existing['updated_at'] = gmdate('c');
            $workers[$workerId] = $existing;
            $imported++;
        }

        saveRawWorkers($workers);
        $synced = loadWorkersSynced();

        jsonResponse([
            'ok' => true,
            'imported_count' => $imported,
            'workers' => $synced,
        ]);
    }

    if ($action === 'delete_worker' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        requireAdminPin();
        $body = readJsonBody();
        $workerId = normalizeWorkerId((string) ($body['worker_id'] ?? ''));
        if ($workerId === '') {
            jsonResponse(['error' => 'Worker ID tidak valid.'], 422);
        }

        $workers = loadRawWorkers();
        if (!isset($workers[$workerId])) {
            jsonResponse(['error' => 'Worker tidak ditemukan.'], 404);
        }

        $pdfFile = (string) ($workers[$workerId]['signed_pdf_file'] ?? '');
        if ($pdfFile !== '') {
            $fullPath = SIGNED_PDFS_DIR . '/' . basename($pdfFile);
            if (is_file($fullPath)) {
                @unlink($fullPath);
            }
        }

        unset($workers[$workerId]);
        saveRawWorkers($workers);

        jsonResponse([
            'ok' => true,
            'deleted_worker_id' => $workerId,
        ]);
    }

    if ($action === 'download_signed_pdf' && $_SERVER['REQUEST_METHOD'] === 'GET') {
        requireAdminPin(true);
        $workerId = normalizeWorkerId((string) ($_GET['worker_id'] ?? ''));
        if ($workerId === '') {
            jsonResponse(['error' => 'Worker ID tidak valid.'], 422);
        }

        $workers = loadRawWorkers();
        $w = $workers[$workerId] ?? null;
        $pdfFile = is_array($w) ? (string) ($w['signed_pdf_file'] ?? '') : '';
        $fullPath = $pdfFile !== '' ? SIGNED_PDFS_DIR . '/' . basename($pdfFile) : '';

        if ($fullPath === '' || !is_file($fullPath)) {
            jsonResponse(['error' => 'File PDF bertanda tangan belum tersedia.'], 404);
        }

        $downloadName = (string) ($w['signed_pdf_filename'] ?? '');
        if ($downloadName === '') {
            $downloadName = safeWorkerFileSlug($workerId) . '_signed.pdf';
        }
        $downloadName = preg_replace('/[^A-Za-z0-9._\- ]+/', '_', $downloadName) ?: 'signed.pdf';
        $disposition = (($_GET['inline'] ?? '') === '1') ? 'inline' : 'attachment';

        header('Content-Type: application/pdf');
        header('Content-Disposition: ' . $disposition . '; filename="' . $downloadName . '"');
        header('Content-Length: ' . (string) filesize($fullPath));
        header('Cache-Control: private, no-store');
        readfile($fullPath);
        exit;
    }

    if ($action === 'public_workers' && $_SERVER['REQUEST_METHOD'] === 'GET') {
        $workers = loadWorkersFast();
        $targetId = normalizeWorkerId((string) ($_GET['id'] ?? ''));

        if ($targetId !== '') {
            foreach ($workers as $w) {
                if ($w['worker_id'] === $targetId) {
                    jsonResponse(['worker' => toPublicWorker($w)]);
                }
            }
            jsonResponse(['error' => 'Worker ID tidak ditemukan.'], 404);
        }

        $publicList = array_map('toPublicWorker', $workers);
        jsonResponse(['workers' => $publicList]);
    }

    if ($action === 'upload_signed_pdf' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        $workerId = normalizeWorkerId((string) ($_POST['worker_id'] ?? ''));
        if ($workerId === '') {
            jsonResponse(['error' => 'Worker ID wajib diisi.'], 422);
        }

        loadWorkersSynced();
        $workers = loadRawWorkers();
        if (!isset($workers[$workerId]) || !is_array($workers[$workerId])) {
            jsonResponse(['error' => 'Worker ID tidak ditemukan.'], 404);
        }

        if (!isset($_FILES['signed_pdf']) || $_FILES['signed_pdf']['error'] !== UPLOAD_ERR_OK) {
            jsonResponse(['error' => 'File PDF wajib dipilih dan tidak boleh gagal upload.'], 422);
        }

        $tmpPath = (string) $_FILES['signed_pdf']['tmp_name'];
        $origName = trim((string) ($_FILES['signed_pdf']['name'] ?? 'signed.pdf'));
        $fileSize = (int) ($_FILES['signed_pdf']['size'] ?? 0);

        if ($fileSize <= 0 || $fileSize > 20 * 1024 * 1024) {
            jsonResponse(['error' => 'Ukuran file PDF tidak valid (maks 20 MB).'], 422);
        }

        $ext = strtolower(pathinfo($origName, PATHINFO_EXTENSION));
        $head = file_get_contents($tmpPath, false, null, 0, 5);
        if ($ext !== 'pdf' || $head !== '%PDF-') {
            jsonResponse(['error' => 'File harus berupa dokumen PDF yang valid (.pdf).'], 422);
        }

        ensureDir(SIGNED_PDFS_DIR);
        $storedName = safeWorkerFileSlug($workerId) . '_signed.pdf';
        $destPath = SIGNED_PDFS_DIR . '/' . $storedName;

        if (!move_uploaded_file($tmpPath, $destPath)) {
            jsonResponse(['error' => 'Gagal menyimpan file PDF di server.'], 500);
        }

        $workers[$workerId]['signed_pdf_file'] = $storedName;
        $workers[$workerId]['signed_pdf_filename'] = mb_substr($origName !== '' ? $origName : $storedName, 0, 180);
        $workers[$workerId]['is_signed'] = true;
        $workers[$workerId]['signed_at'] = gmdate('c');
        $workers[$workerId]['updated_at'] = gmdate('c');
        saveRawWorkers($workers);

        $synced = loadWorkersSynced();
        $publicWorker = null;
        foreach ($synced as $item) {
            if ($item['worker_id'] === $workerId) {
                $publicWorker = toPublicWorker($item);
                break;
            }
        }

        jsonResponse([
            'ok' => true,
            'worker' => $publicWorker,
        ]);
    }

    jsonResponse(['error' => 'Endpoint not found.'], 404);
} catch (Throwable $e) {
    jsonResponse(['error' => $e->getMessage()], 500);
}
