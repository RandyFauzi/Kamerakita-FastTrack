# KameraKita — Project FastTrack

Web uploader mobile-first untuk pengumpulan rekaman video langsung ke **Google Drive** menggunakan **Google Drive Resumable Upload API** (chunk 5 MB, auto-retry, auto-detect durasi video, Screen Wake Lock, dan folder otomatis per Tanggal/Task).

## Struktur File
- `index.html` — Form upload mobile-first (desain KameraKita + searchable dropdown task)
- `admin.html` — Halaman rekap & link preview/download video (dilindungi `ADMIN_PIN`)
- `api.php` — Backend API PHP (zero Composer dependencies)
- `lib/Env.php` — Loader `.env`
- `lib/TasksCatalog.php` — Daftar 6 kategori & 54 task Skilled Trades
- `lib/GoogleDriveService.php` — Client Google Drive API v3 (OAuth2 Refresh Token + Resumable Upload)
- `assets/` — Aset visual lokal dari Figma
- `.htaccess` — Proteksi akses langsung ke `.env`, `data/`, dan `lib/`

## Cara Setup Google Drive API (OAuth2 Refresh Token)
1. Buka [Google Cloud Console](https://console.cloud.google.com/) → buat project baru (misal `KameraKita FastTrack`).
2. Aktifkan **Google Drive API** di menu **APIs & Services → Library**.
3. Masuk ke **APIs & Services → OAuth consent screen**:
   - Pilih **External**, isi nama app, dan tambahkan email Google Drive Anda di **Test users** (atau Publish app agar Refresh Token tidak kadaluarsa tiap 7 hari!).
4. Masuk ke **APIs & Services → Credentials → Create Credentials → OAuth client ID**:
   - Application type: **Web application**
   - Authorized redirect URIs: `https://developers.google.com/oauthplayground`
   - Salin **Client ID** dan **Client Secret**.
5. Buka [OAuth 2.0 Playground](https://developers.google.com/oauthplayground/):
   - Klik ikon gerigi (kanan atas) → centang **Use your own OAuth credentials** → masukkan Client ID & Client Secret.
   - Di sebelah kiri, pilih `Drive API v3` → `https://www.googleapis.com/auth/drive` (agar bisa mengakses folder yang sudah dibuat manual di Drive).
   - Klik **Authorize APIs** → login dengan akun Google Drive tujuan → klik **Exchange authorization code for tokens**.
   - Salin **Refresh token**.
6. Buat 1 folder utama di Google Drive (misal `FastTrack Uploads`), buka foldernya, lalu salin ID folder dari URL (`https://drive.google.com/drive/folders/<FOLDER_ID>`).
7. Masukkan ke `.env`:
   - `GOOGLE_CLIENT_ID`
   - `GOOGLE_CLIENT_SECRET`
   - `GOOGLE_REFRESH_TOKEN`
   - `GOOGLE_DRIVE_ROOT_FOLDER_ID`

## Opsional: Auto-Rekap ke Google Sheets
1. Buka Google Sheets → **Extensions → Apps Script**.
2. Tempel kode ini lalu **Deploy → New deployment → Web app** (*Who has access: Anyone*):
```javascript
function doPost(e) {
  const sheet = SpreadsheetApp.getActiveSpreadsheet().getActiveSheet();
  const data = JSON.parse(e.postData.contents);
  sheet.appendRow([
    data.created_at,
    data.full_name,
    data.record_location,
    data.task_category,
    data.task_name,
    data.duration_text,
    data.total_bytes,
    data.drive_filename,
    data.drive_url
  ]);
  return ContentService.createTextOutput(JSON.stringify({ ok: true }))
    .setMimeType(ContentService.MimeType.JSON);
}
```
3. Salin URL Web App ke `GOOGLE_SHEETS_WEBHOOK_URL` di `.env`.
