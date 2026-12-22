<?php

declare(strict_types=1);

require_once __DIR__ . '/lib/Env.php';
require_once __DIR__ . '/lib/TasksCatalog.php';
require_once __DIR__ . '/lib/GoogleDriveService.php';

Env::load(__DIR__ . '/.env');

header('Content-Type: application/json; charset=utf-8');
header('X-Content-Type-Options: nosniff');

const DEFAULT_CHUNK_SIZE = 8388608; // 8 MB (32 * 256 KB — optimal for 1-10 GB Google Drive resumable uploads)
const DATA_DIR = __DIR__ . '/data';
const SESSIONS_DIR = DATA_DIR . '/sessions';
const SUBMISSIONS_FILE = DATA_DIR . '/submissions.jsonl';
const WORKERS_FILE = DATA_DIR . '/workers.json';
const SIGNED_PDFS_DIR = DATA_DIR . '/signed_pdfs';
const LOCAL_STORAGE_DIR = __DIR__ . '/storage';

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

    if ($action === 'init' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        $body = readJsonBody();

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

        $dateFolder = gmdate('Y-m-d');
        $taskSlug = slugify($taskName, 'task');
        $nameSlug = slugify($fullName, 'contributor');
        $sessionId = generateUuidV4();
        $shortId = substr(str_replace('-', '', $sessionId), 0, 8);
        $cleanFilename = "{$nameSlug}_{$shortId}.{$ext}";
        $taskCategory = TasksCatalog::findCategory($taskName) ?? 'General';

        $drive = createDriveClient();
        ensureDir(SESSIONS_DIR);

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
                'full_name' => $fullName,
                'record_location' => $recordLocation,
                'city' => $city,
                'device_model' => $deviceModel,
                'working_business' => $workingBusiness,
                'utc_offset' => $utcOffset,
                'session_start_local' => $sessionStartLocal,
                'task_category' => $taskCategory,
                'task_name' => $taskName,
                'duration_seconds' => max(0, $durationSeconds),
                'duration_text' => $durationText !== '' ? $durationText : formatDuration(max(0, $durationSeconds)),
                'original_filename' => $filename,
                'drive_filename' => $cleanFilename,
                'drive_folder_path' => "{$taskCategory}/{$taskName}",
                'content_type' => $contentType,
                'total_bytes' => $totalBytes,
                'chunk_size' => $chunkSize,
                'total_parts' => $totalParts,
            ];

            file_put_contents(
                SESSIONS_DIR . "/{$sessionId}.json",
                json_encode($session, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE)
            );

            jsonResponse([
                'upload_session_id' => $sessionId,
                'driver' => 'gdrive_resumable',
                'resumable_uri' => $resumableUri,
                'chunk_size' => $chunkSize,
                'total_parts' => $totalParts,
                'drive_filename' => $cleanFilename,
            ]);
        }

        // Local fallback when Google Drive credentials are not yet configured
        $objectKey = "fasttrack/{$dateFolder}/{$taskSlug}/{$cleanFilename}";
        $session = [
            'id' => $sessionId,
            'driver' => 'server_chunks',
            'status' => 'uploading',
            'created_at' => gmdate('c'),
            'full_name' => $fullName,
            'task_category' => $taskCategory,
            'task_name' => $taskName,
            'duration_seconds' => max(0, $durationSeconds),
            'duration_text' => $durationText !== '' ? $durationText : formatDuration(max(0, $durationSeconds)),
            'original_filename' => $filename,
            'drive_filename' => $cleanFilename,
            'object_key' => $objectKey,
            'content_type' => $contentType,
            'total_bytes' => $totalBytes,
            'chunk_size' => $chunkSize,
            'total_parts' => $totalParts,
        ];

        file_put_contents(
            SESSIONS_DIR . "/{$sessionId}.json",
            json_encode($session, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE)
        );

        jsonResponse([
            'upload_session_id' => $sessionId,
            'driver' => 'server_chunks',
            'chunk_size' => $chunkSize,
            'total_parts' => $totalParts,
        ]);
    }

    if ($action === 'upload_part' && $_SERVER['REQUEST_METHOD'] === 'POST') {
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
        if (!is_array($session) || ($session['driver'] ?? '') !== 'server_chunks' || ($session['status'] ?? '') !== 'uploading') {
            jsonResponse(['error' => 'Upload session is not active for server chunks.'], 422);
        }
        if ($partNumber < 1 || $partNumber > (int) $session['total_parts']) {
            jsonResponse(['error' => 'Part number out of range.'], 422);
        }
        if (!isset($_FILES['chunk']) || $_FILES['chunk']['error'] !== UPLOAD_ERR_OK) {
            jsonResponse(['error' => 'Chunk upload failed.'], 422);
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
        $body = readJsonBody();
        $sessionId = trim((string) ($body['upload_session_id'] ?? ''));
        $driveFileId = trim((string) ($body['drive_file_id'] ?? ''));
        $driveWebViewLink = trim((string) ($body['drive_web_view_link'] ?? ''));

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

        if ($session['driver'] === 'gdrive_resumable') {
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
        file_put_contents($sessionFile, json_encode($session, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE));

        $record = [
            'id' => $session['id'],
            'created_at' => $session['completed_at'],
            'full_name' => $session['full_name'],
            'record_location' => $session['record_location'] ?? '',
            'city' => $session['city'] ?? '',
            'device_model' => $session['device_model'] ?? '',
            'working_business' => $session['working_business'] ?? 'no',
            'utc_offset' => $session['utc_offset'] ?? '+08:00',
            'session_start_local' => $session['session_start_local'] ?? '',
            'task_category' => $session['task_category'],
            'task_name' => $session['task_name'],
            'duration_seconds' => $session['duration_seconds'],
            'duration_text' => $session['duration_text'],
            'total_bytes' => $session['total_bytes'],
            'original_filename' => $session['original_filename'],
            'drive_filename' => $session['drive_filename'] ?? $session['original_filename'],
            'drive_file_id' => $driveFileId,
            'drive_url' => $driveWebViewLink !== '' ? $driveWebViewLink : ('storage/' . ltrim((string) ($session['object_key'] ?? ''), '/')),
            'driver' => $session['driver'],
        ];

        ensureDir(DATA_DIR);
        file_put_contents(
            SUBMISSIONS_FILE,
            json_encode($record, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE) . "\n",
            FILE_APPEND | LOCK_EX
        );

        notifyGoogleSheets($record);

        jsonResponse([
            'ok' => true,
            'submission' => $record,
        ]);
    }

    if ($action === 'abort' && $_SERVER['REQUEST_METHOD'] === 'POST') {
        $body = readJsonBody();
        $sessionId = trim((string) ($body['upload_session_id'] ?? ''));

        if (preg_match('/^[a-f0-9\-]{36}$/', $sessionId)) {
            $sessionFile = SESSIONS_DIR . "/{$sessionId}.json";
            if (is_file($sessionFile)) {
                $session = json_decode((string) file_get_contents($sessionFile), true);
                if (is_array($session) && ($session['status'] ?? '') === 'uploading') {
                    $session['status'] = 'aborted';
                    file_put_contents($sessionFile, json_encode($session, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE));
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

        if (($found['driver'] ?? '') === 'gdrive_resumable' && !empty($found['drive_file_id'])) {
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
        $workers = loadWorkersSynced();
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
