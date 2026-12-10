# Ant Multi AI

Pengalih akun asisten AI untuk Android — kelola banyak akun AI (Muse) dalam satu aplikasi, masing-masing dengan sesi WebView terisolasi.

> **Status:** Tahap 0 (fondasi & rebrand). MVP: akun Muse + direct chat via WebView. APK dirakit lewat GitHub Actions (lihat `.github/workflows/android-hello.yml`).

## Asal-usul & lisensi

Aplikasi ini adalah rebuild dari [multi-agent-account-manager](https://github.com/ldjx7/multi-agent-account-manager) karya **ldjx7**, berlisensi **Apache-2.0** (lihat `LICENSE`). Kode asli dipakai apa adanya kecuali perubahan di bawah ini.

## Yang berubah dari versi asli

- **Identitas:** nama "Ant Multi AI", package id `id.bona.antmultiai`, ikon semut chibi baru, palet hijau daun `#15803D` + madu `#B45309`.
- **Bahasa:** ditambah locale Bahasa Indonesia (`id`); string yang belum diterjemahkan tampil Mandarin dulu (bukan crash).
- **Provider:** hanya **Muse**. Provider lain (Hark, Cue, Doubao/Xiaodou, ChatGPT Dot, API/CLI, situs kustom) dicoret dari scope.
- **Dihapus:** server sync/relay resmi pembuat asli (tidak dipakai), modal komunitas & sponsor beserta aset QR donasi, dan penawaran update dari repo asli (cek update dalam aplikasi nonaktif sampai repo GitHub sendiri tersedia).
- **Scope:** Android saja. Desktop, iOS, dan ekstensi browser tidak dibangun.

## Build

Prasyarat: Node 22, Rust 1.85+ (stable), Android SDK (platform android-36/37, build-tools 37.0.0), NDK 28.2.13676358, Java 17, Go 1.25 (untuk sing-box mobile).

```bash
npm install
npm run build
npm run tauri -- android init --ci --skip-targets-install
npm run tauri -- android build --apk --ci   # debug; butuh Gradle (tidak jalan di semua VM)
```

APK debug: `src-tauri/gen/android/app/build/outputs/apk/universal/debug/*.apk`.
APK rilis wajib signing dengan keystore sendiri (bukan keystore pembuat asli).

## Kredit

- Proyek asli & lisensi Apache-2.0: [ldjx7/multi-agent-account-manager](https://github.com/ldjx7/multi-agent-account-manager)
- Ikon semut chibi "Semut Daun": dibuat untuk proyek ini.
- Dibangun untuk MTs N 4 Kulon Progo (Bona).
