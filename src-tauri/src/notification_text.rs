//! Konstruksi teks notifikasi sistem: cuplikan ringkas untuk keadaan
//! tertutup, dan detail utuh untuk keadaan terbuka.
//!
//! Kenapa modul ini ada: sampai 0.8 aplikasi hanya mengirim
//! `title` + `body` ke plugin notifikasi, dan body itu sendiri sudah
//! dipotong di sumber (80 karakter untuk pesan, 120 untuk
//! persetujuan). Android tetap menggambar chevron pada anak grup,
//! tapi tidak ada apa-apa di baliknya — rekaman HP 21 Des 2026
//! menunjukkan badan notifikasinya bahkan hilang saat dibuka.
//! Pluginnya sebenarnya mendukung tampilan terbuka sejak lama:
//! `large_body` menjadi `NotificationCompat.BigTextStyle` di sisi
//! Kotlin. Yang kurang cuma isinya, dan isi itu yang disusun di sini.
//!
//! BigTextStyle dipilih, bukan InboxStyle: pesan Muse itu paragraf
//! panjang dengan baris baru, sedangkan InboxStyle memotong tiap
//! baris jadi satu baris tampilan (maksimal lima), jadi paragrafnya
//! tetap hilang. MessagingStyle memang paling mirip aplikasi chat,
//! tapi plugin ini tidak mendukungnya sama sekali (di Kotlin-nya
//! masih komentar TODO).
//!
//! Modul ini murni teks — tanpa Tauri, tanpa jaringan — supaya
//! konstruksi detailnya bisa diuji persis seperti yang dikirim ke
//! sistem. Bahasa memakai kode yang sama dengan sisa aplikasi:
//! 1 Inggris, 2 Indonesia. Kode lama 0 (Mandarin) dinormalisasi ke
//! Indonesia — Mandarin tidak boleh tampil (aturan Kakak 2026-12-13,
//! ditegaskan lagi 2026-12-24).

/// Batas ukuran detail, dalam unit UTF-16 (satuan yang dipakai
/// Android/Java untuk panjang string, jadi emoji dihitung dua).
///
/// `NotificationCompat` sendiri memangkas tiap teks notifikasi pada
/// 5 × 1024 = 5.120 unit tanpa memberi tahu siapa pun; transaksi
/// Binder juga terbatas ±1 MB untuk semuanya. Berhenti di 5.000
/// berarti penanda "dipotong" dari kami masih ikut terkirim, bukan
/// justru jadi bagian pertama yang dibuang sistem. Catatan jujur:
/// SystemUI tetap membatasi tinggi tampilan terbuka per perangkat,
/// jadi detail sepanjang ini belum tentu seluruhnya terlihat
/// sekaligus — ketukan pada notifikasi yang membuka chat utuhnya.
pub const DETAIL_MAX_UTF16_UNITS: usize = 5_000;

/// Panjang cuplikan keadaan tertutup. Android hanya menampilkan satu
/// baris di sana, jadi cuplikan pendek memang tempatnya — yang salah
/// selama ini bukan cuplikannya, melainkan tidak adanya detail.
const PREVIEW_MAX_CHARS: usize = 80;
/// Persetujuan boleh sedikit lebih panjang di keadaan tertutup,
/// karena judulnya tidak menyebut isi permintaannya.
const APPROVAL_PREVIEW_MAX_CHARS: usize = 120;

/// Satu pesan yang akan masuk notifikasi, isinya utuh apa adanya.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotificationMessage {
  pub text: String,
  pub has_media: bool,
}

impl NotificationMessage {
  pub fn new(text: impl Into<String>, has_media: bool) -> Self {
    Self {
      text: text.into(),
      has_media,
    }
  }
}

/// Teks lengkap satu notifikasi sistem.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotificationText {
  /// Cuplikan satu baris untuk keadaan tertutup.
  pub body: String,
  /// Isi utuh untuk keadaan terbuka (`large_body` / BigTextStyle).
  /// Selalu terisi, termasuk untuk kabar pendek: chevron yang
  /// digambar sistem tidak boleh lagi membuka ruang kosong.
  pub detail: String,
  /// Ringkasan singkat di samping judul saat terbuka, mis. "3 pesan
  /// baru". `None` bila judul dan detailnya sudah cukup.
  pub summary: Option<String>,
}

impl NotificationText {
  /// Kabar satu kalimat (kesehatan akun, dan sejenisnya): detailnya
  /// kalimat itu sendiri, supaya keadaan terbuka tidak lebih kosong
  /// daripada keadaan tertutup.
  pub fn simple(text: impl Into<String>) -> Self {
    let text = text.into();
    Self {
      detail: text.clone(),
      body: text,
      summary: None,
    }
  }
}

/// Kode bahasa dinormalisasi sekali di sini: hanya Inggris (1) yang
/// dibedakan, sisanya Indonesia. Argumen Mandarin pada `pick` tinggal
/// penanda historis dan tidak pernah dipilih.
fn norm_language(language: u8) -> u8 {
  if language == 1 { 1 } else { 2 }
}

fn pick<'a>(language: u8, _chinese: &'a str, english: &'a str, indonesian: &'a str) -> &'a str {
  if norm_language(language) == 1 {
    english
  } else {
    indonesian
  }
}

fn utf16_len(text: &str) -> usize {
  text.chars().map(char::len_utf16).sum()
}

/// Potong pada batas karakter menurut unit UTF-16, tanpa pernah
/// membelah satu karakter jadi separuh pasangan surogat.
fn truncate_utf16(text: &str, max_units: usize) -> String {
  let mut out = String::new();
  let mut used = 0;
  for ch in text.chars() {
    if used + ch.len_utf16() > max_units {
      break;
    }
    used += ch.len_utf16();
    out.push(ch);
  }
  out
}

/// Rapikan teks pesan tanpa mengorbankan baris barunya: samakan akhir
/// baris, buang spasi di ujung baris, dan mampatkan baris kosong
/// beruntun jadi paling banyak satu. Paragraf, daftar, dan baris kode
/// tetap terbaca sebagai dirinya.
fn clean_detail_text(text: &str) -> String {
  let normalized = text.replace("\r\n", "\n").replace('\r', "\n");
  let mut lines: Vec<&str> = Vec::new();
  for line in normalized.lines() {
    let line = line.trim_end();
    if line.trim().is_empty() && (lines.is_empty() || lines.last().is_some_and(|l| l.is_empty())) {
      continue;
    }
    lines.push(if line.trim().is_empty() { "" } else { line });
  }
  while lines.last().is_some_and(|l| l.is_empty()) {
    lines.pop();
  }
  lines.join("\n")
}

fn media_label(language: u8) -> &'static str {
  pick(language, "[图片/附件]", "[Image or attachment]", "[Gambar atau lampiran]")
}

/// Isi satu pesan untuk detail: teks utuh, label lampiran bila ada
/// media, dan label itu saja bila pesannya memang tanpa teks.
fn message_detail(message: &NotificationMessage, language: u8) -> String {
  let text = clean_detail_text(&message.text);
  match (text.is_empty(), message.has_media) {
    (true, true) => media_label(language).to_string(),
    (true, false) => pick(
      language,
      "（消息没有文字内容）",
      "(message has no text)",
      "(pesan tanpa teks)",
    )
    .to_string(),
    (false, true) => format!("{text}\n{}", media_label(language)),
    (false, false) => text,
  }
}

fn truncated_marker(language: u8) -> &'static str {
  pick(
    language,
    "…[已截断，打开聊天查看完整内容]",
    "… [truncated — open the chat for the full text]",
    "… [dipotong — buka chat untuk teks utuh]",
  )
}

/// Bagi anggaran detail ke beberapa butir dengan pengisian merata:
/// butir pendek mengambil persis kebutuhannya, sisanya dibagi sama
/// rata ke butir yang masih kekurangan. Tanpa ini, satu pesan pertama
/// yang sangat panjang akan memakan seluruh anggaran dan pesan-pesan
/// sesudahnya hilang dari detail — persis keluhan awalnya, cuma
/// pindah tempat.
fn allocate(lengths: &[usize], budget: usize) -> Vec<usize> {
  let mut alloc = vec![0usize; lengths.len()];
  let mut remaining = budget;
  let mut open: Vec<usize> = (0..lengths.len()).collect();
  while !open.is_empty() && remaining > 0 {
    let share = remaining / open.len();
    if share == 0 {
      // Anggaran tersisa lebih kecil dari jumlah butir: berikan satu
      // unit ke butir-butir pertama yang masih kekurangan.
      for &i in &open {
        if remaining == 0 {
          break;
        }
        if alloc[i] < lengths[i] {
          alloc[i] += 1;
          remaining -= 1;
        }
      }
      break;
    }
    let mut still_open = Vec::new();
    let mut progressed = false;
    for i in open {
      let want = lengths[i] - alloc[i];
      let give = want.min(share);
      if give > 0 {
        alloc[i] += give;
        remaining -= give;
        progressed = true;
      }
      if alloc[i] < lengths[i] {
        still_open.push(i);
      }
    }
    open = still_open;
    if !progressed {
      break;
    }
  }
  alloc
}

/// Rakit detail dari kepala (boleh kosong) dan butir-butir berurutan,
/// menghormati [`DETAIL_MAX_UTF16_UNITS`] termasuk penanda potongnya.
fn assemble_detail(header: &str, items: &[String], language: u8) -> String {
  if items.is_empty() {
    return truncate_utf16(header, DETAIL_MAX_UTF16_UNITS);
  }
  let separator = "\n\n";
  let overhead = if header.is_empty() {
    0
  } else {
    utf16_len(header) + utf16_len(separator)
  } + utf16_len(separator) * items.len().saturating_sub(1);
  let budget = DETAIL_MAX_UTF16_UNITS.saturating_sub(overhead);
  let lengths: Vec<usize> = items.iter().map(|i| utf16_len(i)).collect();
  let rendered: Vec<String> = if lengths.iter().sum::<usize>() <= budget {
    items.to_vec()
  } else {
    let marker = truncated_marker(language);
    let marker_len = utf16_len(marker);
    allocate(&lengths, budget)
      .iter()
      .zip(items)
      .zip(&lengths)
      .map(|((&alloc, item), &len)| {
        if alloc >= len {
          item.clone()
        } else if alloc > marker_len + 1 {
          // Penanda ikut di dalam jatah butir ini, jadi ia tidak
          // pernah mendorong detail melewati batas sistem.
          let head = truncate_utf16(item, alloc - marker_len);
          format!("{}{marker}", head.trim_end())
        } else if alloc > 0 {
          truncate_utf16("…", alloc)
        } else {
          String::new()
        }
      })
      .collect()
  };
  let mut parts: Vec<&str> = Vec::new();
  if !header.is_empty() {
    parts.push(header);
  }
  parts.extend(rendered.iter().map(String::as_str).filter(|p| !p.is_empty()));
  parts.join(separator)
}

/// Cuplikan satu baris: whitespace dimampatkan dan ujungnya diberi
/// elipsis bila terpotong. Hanya untuk keadaan tertutup.
pub fn preview(content: &str, has_media: bool, language: u8) -> String {
  preview_with_limit(content, has_media, language, PREVIEW_MAX_CHARS)
}

fn preview_with_limit(content: &str, has_media: bool, language: u8, max_chars: usize) -> String {
  let collapsed = content.split_whitespace().collect::<Vec<_>>().join(" ");
  let trimmed = collapsed.trim();
  if trimmed.is_empty() {
    return match (has_media, norm_language(language)) {
      (true, 1) => "[Image or attachment received]",
      (false, 1) => "New reply received",
      (true, _) => "[Gambar atau lampiran diterima]",
      (false, _) => "Balasan baru diterima",
    }
    .to_string();
  }
  let mut chars = trimmed.chars();
  let head: String = chars.by_ref().take(max_chars).collect();
  if chars.next().is_some() {
    format!("{}…", head.trim_end())
  } else {
    head
  }
}

fn numbered(items: Vec<String>) -> Vec<String> {
  if items.len() < 2 {
    return items;
  }
  let total = items.len();
  items
    .into_iter()
    .enumerate()
    .map(|(i, item)| format!("[{}/{total}] {item}", i + 1))
    .collect()
}

fn message_count_summary(count: usize, language: u8) -> String {
  match norm_language(language) {
    1 => format!("{count} new messages"),
    _ => format!("{count} pesan baru"),
  }
}

/// Balasan dari jalur mana pun (streaming, grup, sinkronisasi):
/// cuplikannya pesan terakhir, detailnya semua pesan berurutan.
pub fn reply_text(messages: &[NotificationMessage], language: u8) -> NotificationText {
  messages_text(messages, language, None)
}

/// Giliran pengguna selesai dikerjakan.
pub fn turn_finished_text(messages: &[NotificationMessage], language: u8) -> NotificationText {
  let label = pick(language, "已完成", "Finished", "Selesai mengerjakan");
  messages_text(messages, language, Some(label))
}

/// Pesan baru tanpa giliran pengguna di antaranya.
pub fn new_messages_text(messages: &[NotificationMessage], language: u8) -> NotificationText {
  // Beberapa pesan sudah disebut hitungannya sendiri ("3 pesan
  // baru"), jadi labelnya hanya untuk yang tunggal.
  let label = (messages.len() < 2)
    .then(|| pick(language, "新消息", "New message", "Pesan baru"));
  messages_text(messages, language, label)
}

fn messages_text(
  messages: &[NotificationMessage],
  language: u8,
  label: Option<&str>,
) -> NotificationText {
  let count = messages.len();
  let last = messages.last();
  let last_preview = last
    .map(|m| preview(&m.text, m.has_media, language))
    .unwrap_or_else(|| preview("", false, language));
  let body = if count > 1 {
    let latest = match norm_language(language) {
      1 => format!("{count} new messages, latest: {last_preview}"),
      _ => format!("{count} pesan baru, terakhir: {last_preview}"),
    };
    match label {
      Some(label) => format!("{label} — {latest}"),
      None => latest,
    }
  } else {
    match label {
      Some(label) => format!("{label}: {last_preview}"),
      None => last_preview,
    }
  };
  // Keadaan terbuka menggantikan body sepenuhnya, jadi kepalanya
  // harus menyebut lagi ini kabar apa dan berapa pesan — kalau tidak,
  // yang membuka cuma melihat paragraf tanpa konteks.
  let header = match (label, count > 1) {
    (Some(label), true) => format!("{label} · {}", message_count_summary(count, language)),
    (Some(label), false) => label.to_string(),
    (None, true) => message_count_summary(count, language),
    (None, false) => String::new(),
  };
  let items = numbered(
    messages
      .iter()
      .map(|m| message_detail(m, language))
      .collect(),
  );
  NotificationText {
    body,
    detail: assemble_detail(&header, &items, language),
    summary: (count > 1).then(|| message_count_summary(count, language)),
  }
}

/// Ringkasan persetujuan apa adanya, kecuali ringkasan bawaan
/// berbahasa Mandarin dari `build_muse_approval_request`, yang tidak
/// boleh tampil untuk id/en. Tidak ada pemotongan di sini lagi:
/// cuplikan dan detail yang mengatur panjangnya masing-masing.
pub fn approval_summary(summary: &str, language: u8) -> String {
  let cleaned = clean_detail_text(summary);
  let generic = pick(
    language,
    "需要授权或输入确认信息以继续",
    "Approval or additional information is required.",
    "Perlu persetujuan atau informasi tambahan untuk melanjutkan.",
  )
  .to_string();
  if cleaned.is_empty() {
    return generic;
  }
  // Ringkasan bawaan berbahasa Mandarin dari jalur izin mana pun
  // diterjemahkan di sini; ringkasan lain yang masih mengandung CJK
  // (mis. teks halaman/server) tidak diteruskan mentah ke notifikasi.
  let known = match cleaned.as_str() {
    "Muse 请求授权确认" => Some(pick(
      language,
      "Muse 请求授权确认",
      "Muse is requesting approval confirmation",
      "Muse meminta konfirmasi izin",
    )),
    "Cue 需要授权确认" => Some(pick(
      language,
      "Cue 需要授权确认",
      "Cue needs approval confirmation",
      "Cue memerlukan konfirmasi izin",
    )),
    "Hark 请求授权确认" => Some(pick(
      language,
      "Hark 请求授权确认",
      "Hark is requesting approval confirmation",
      "Hark meminta konfirmasi izin",
    )),
    "页面需要输入验证信息后才能继续" => Some(pick(
      language,
      "页面需要输入验证信息后才能继续",
      "The page needs verification info to continue",
      "Halaman memerlukan info verifikasi untuk melanjutkan",
    )),
    "页面需要授权或输入确认信息以继续" | "需要授权或输入确认信息以继续" => {
      return generic;
    }
    _ => None,
  };
  if let Some(text) = known {
    return text.to_string();
  }
  if let Some(rest) = cleaned.strip_prefix("等待确认：") {
    let inner = approval_summary(rest, language);
    return match norm_language(language) {
      1 => format!("Waiting for confirmation: {inner}"),
      _ => format!("Menunggu konfirmasi: {inner}"),
    };
  }
  if cleaned.chars().any(|c| ('\u{3400}'..='\u{9fff}').contains(&c)) {
    return generic;
  }
  cleaned
}

/// Persetujuan yang tertunda: semua ringkasannya masuk detail,
/// berurutan seperti yang ditemukan, bukan cuma yang pertama.
/// `announce` menambahkan "perlu konfirmasi Anda" di cuplikan —
/// jalur streaming sudah menyebutnya di judul, jadi tidak perlu dua
/// kali.
pub fn approvals_text(summaries: &[String], language: u8, announce: bool) -> NotificationText {
  let cleaned: Vec<String> = summaries
    .iter()
    .map(|s| approval_summary(s, language))
    .collect();
  let count = cleaned.len();
  let first_preview = cleaned
    .first()
    .map(|s| preview_with_limit(s, false, language, APPROVAL_PREVIEW_MAX_CHARS))
    .unwrap_or_else(|| approval_summary("", language));
  let waiting = match norm_language(language) {
    1 => format!("{count} confirmations are waiting for you"),
    _ => format!("Ada {count} permintaan konfirmasi menunggu Anda"),
  };
  let body = if count > 1 {
    match norm_language(language) {
      1 => format!("{waiting}, including: {first_preview}"),
      _ => format!("{waiting}, salah satunya: {first_preview}"),
    }
  } else if announce {
    match norm_language(language) {
      1 => format!("Your confirmation is needed: {first_preview}"),
      _ => format!("Perlu konfirmasi Anda: {first_preview}"),
    }
  } else {
    first_preview
  };
  let header = if count > 1 {
    waiting.clone()
  } else {
    pick(
      language,
      "需要你确认",
      "Your confirmation is needed",
      "Perlu konfirmasi Anda",
    )
    .to_string()
  };
  NotificationText {
    body,
    detail: assemble_detail(&header, &numbered(cleaned), language),
    summary: (count > 1).then_some(waiting),
  }
}

/// Riwayat berubah tapi isinya tidak terbaca. Detailnya menjelaskan
/// persis itu, bukan mengulang satu kalimat yang sama — orang yang
/// membuka chevron berhak tahu kenapa isinya tidak dikutip.
pub fn activity_text(language: u8) -> NotificationText {
  // Bahasa 0 sengaja jatuh ke Indonesia di sini, seperti sebelum
  // modul ini ada: kabar cadangan ini lahir untuk pemantau Muse dan
  // belum pernah punya teks Mandarin.
  if language == 1 {
    NotificationText {
      body: "There is new activity in this chat".to_string(),
      detail: "There is new activity in this chat.\n\n\
        Ant saw the chat history change and settle, but it could not read the \
        messages themselves, so there is nothing honest to quote here. \
        Tap the notification to open the chat and read it in full."
        .to_string(),
      summary: None,
    }
  } else {
    NotificationText {
      body: "Ada aktivitas baru di chat ini".to_string(),
      detail: "Ada aktivitas baru di chat ini.\n\n\
        Ant melihat riwayat chat-nya berubah lalu mengendap, tapi isi \
        pesannya tidak bisa dibaca, jadi tidak ada yang bisa dikutip di \
        sini dengan jujur. Ketuk notifikasinya untuk membuka chat dan \
        membaca isinya utuh."
        .to_string(),
      summary: None,
    }
  }
}

/// Notifikasi uji dari panel. Detailnya sengaja panjang dan berparagraf:
/// ini cara tercepat membuktikan tampilan terbuka bekerja di HP,
/// tanpa menunggu Muse menjawab dulu.
pub fn test_text(language: u8) -> NotificationText {
  match norm_language(language) {
    1 => NotificationText {
      body: "AI reply notifications are enabled. Expand this notification to check the full detail.".to_string(),
      detail: "Test detail — if you can read this, expanded notifications work.\n\n\
        This paragraph is here on purpose. Before 0.9, Ant only ever sent a short \
        snippet, so the chevron opened onto nothing. Now the full text travels \
        with the notification, line breaks and all.\n\n\
        [1/3] A single message shows up in full, not cut at 80 characters.\n\
        [2/3] Several messages in one batch are numbered like this, in order.\n\
        [3/3] Pending confirmations list every request, not just the first.\n\n\
        Android still limits how tall an expanded notification can be, so a very \
        long reply may not fit on screen all at once. Tapping the notification \
        opens the chat itself, which always has the complete text.\n\n\
        Last line of the test detail. Seeing it means nothing was cut short."
        .to_string(),
      summary: Some("Test notification".to_string()),
    },
    _ => NotificationText {
      body: "Notifikasi balasan AI aktif. Buka notifikasi ini untuk memeriksa detail utuhnya.".to_string(),
      detail: "Detail uji — kalau paragraf ini terbaca, tampilan terbuka sudah bekerja.\n\n\
        Paragraf ini memang sengaja panjang. Sebelum 0.9, Ant hanya pernah \
        mengirim cuplikan pendek, jadi chevron-nya membuka ruang kosong. \
        Sekarang teks utuhnya ikut terkirim bersama notifikasi, lengkap \
        dengan baris barunya.\n\n\
        [1/3] Satu pesan tampil utuh, tidak lagi dipotong di 80 karakter.\n\
        [2/3] Beberapa pesan dalam satu kumpulan diberi nomor seperti ini, berurutan.\n\
        [3/3] Permintaan konfirmasi memuat semua permintaannya, bukan cuma yang pertama.\n\n\
        Android tetap membatasi tinggi notifikasi yang dibuka, jadi balasan yang \
        sangat panjang belum tentu muat terlihat sekaligus. Mengetuk notifikasinya \
        membuka chat itu sendiri, dan di sana teksnya selalu lengkap.\n\n\
        Baris terakhir detail uji. Kalau baris ini terlihat, tidak ada yang terpotong di tengah jalan."
        .to_string(),
      summary: Some("Notifikasi uji".to_string()),
    },
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  fn msg(text: &str) -> NotificationMessage {
    NotificationMessage::new(text, false)
  }

  #[test]
  fn preview_still_collapses_and_cuts_the_collapsed_snippet() {
    assert_eq!(preview("  第一行\n\n第二行  ", false, 0), "第一行 第二行");
    assert_eq!(preview("   ", true, 0), "[Gambar atau lampiran diterima]");
    let long = "啊".repeat(90);
    let out = preview(&long, false, 0);
    assert_eq!(out.chars().count(), 81);
    assert!(out.ends_with('…'));
  }

  #[test]
  fn a_long_message_survives_whole_in_the_detail() {
    // Persis keluhan 21 Des: pesan paragraf panjang yang chevron-nya
    // membuka ruang kosong. Detailnya sekarang pesan itu sendiri.
    let text = "Flyernya sudah jadi, kakak.\n\n\
      Baris ini jauh melewati 80 karakter pertama, dan dulu ia tidak pernah \
      sampai ke sistem sama sekali karena pemotongannya terjadi di sumber, \
      sebelum notifikasinya bahkan dibentuk.\n\n\
      - Logo resmi di tengah atas\n\
      - Bona dan Bonita utuh di dalam adegan\n\
      - Footer hijau tua tipis\n\n\
      Kalau warnanya masih kurang tegas, bilang saja, nanti Bona perbaiki \
      tanpa mengubah susunan yang sudah disetujui.";
    let out = turn_finished_text(&[msg(text)], 2);
    assert!(out.detail.contains(text), "detail harus memuat pesan utuh:\n{}", out.detail);
    assert!(out.detail.starts_with("Selesai mengerjakan"));
    // Baris baru aslinya bertahan, termasuk pemisah paragraf dan daftar.
    assert!(out.detail.contains("jadi, kakak.\n\nBaris ini"));
    assert!(out.detail.contains("- Logo resmi di tengah atas\n- Bona"));
    assert!(!out.detail.contains('…'), "tidak ada yang perlu dipotong di sini");
    assert_eq!(out.summary, None);
    // Cuplikan tertutupnya tetap pendek, dan menyebut kabarnya apa.
    assert!(out.body.starts_with("Selesai mengerjakan: Flyernya"));
    assert!(out.body.chars().count() < 120);
    assert!(out.body.ends_with('…'));
  }

  #[test]
  fn every_message_of_a_batch_is_in_the_detail_in_order() {
    let messages = vec![
      msg("Bona mulai ya, flyernya sedang disusun."),
      NotificationMessage::new("", true),
      msg("Sudah jadi. Tinggal kakak periksa warnanya."),
    ];
    let out = turn_finished_text(&messages, 2);
    assert!(out.detail.starts_with("Selesai mengerjakan · 3 pesan baru"));
    let first = out.detail.find("[1/3] Bona mulai ya").expect("pesan pertama");
    let media = out.detail.find("[2/3] [Gambar atau lampiran]").expect("label lampiran");
    let last = out.detail.find("[3/3] Sudah jadi.").expect("pesan terakhir");
    assert!(first < media && media < last, "urutannya harus seperti di chat");
    assert_eq!(out.summary.as_deref(), Some("3 pesan baru"));
    assert_eq!(
      out.body,
      "Selesai mengerjakan — 3 pesan baru, terakhir: Sudah jadi. Tinggal kakak periksa warnanya."
    );

    // Pesan proaktif memakai kepala dan hitungannya sendiri.
    let out = new_messages_text(&messages, 2);
    assert!(out.detail.starts_with("3 pesan baru\n\n[1/3]"));
    assert!(out.detail.contains("[2/3] [Gambar atau lampiran]"));
  }

  #[test]
  fn media_with_text_keeps_both() {
    let out = reply_text(&[NotificationMessage::new("Ini hasil rendernya.", true)], 2);
    assert_eq!(out.detail, "Ini hasil rendernya.\n[Gambar atau lampiran]");
    assert_eq!(out.body, "Ini hasil rendernya.");
  }

  #[test]
  fn the_size_limit_holds_and_says_so_honestly() {
    // Satu pesan raksasa: berhenti di bawah batas NotificationCompat,
    // penanda potongnya ikut terkirim, dan tidak ada karakter yang
    // terbelah di ujungnya.
    let huge = "panjang sekali 🦉 ".repeat(2_000);
    let out = turn_finished_text(&[msg(&huge)], 2);
    assert!(
      utf16_len(&out.detail) <= DETAIL_MAX_UTF16_UNITS,
      "detail {} unit melewati batas",
      utf16_len(&out.detail)
    );
    assert!(out.detail.ends_with("… [dipotong — buka chat untuk teks utuh]"));
    assert!(utf16_len(&out.detail) > 4_500, "anggarannya benar-benar dipakai");
  }

  #[test]
  fn one_huge_message_cannot_starve_the_rest_of_the_batch() {
    let messages = vec![
      msg(&"a".repeat(20_000)),
      msg("pesan kedua yang pendek"),
      msg("pesan ketiga, yang paling baru"),
    ];
    let out = new_messages_text(&messages, 2);
    assert!(utf16_len(&out.detail) <= DETAIL_MAX_UTF16_UNITS);
    assert!(out.detail.contains("[1/3] aaa"));
    assert!(out.detail.contains("[dipotong — buka chat untuk teks utuh]"));
    assert!(
      out.detail.contains("[2/3] pesan kedua yang pendek"),
      "pesan pendek tidak boleh ikut terpotong:\n{}",
      &out.detail[out.detail.len().saturating_sub(300)..]
    );
    assert!(out.detail.contains("[3/3] pesan ketiga, yang paling baru"));
  }

  #[test]
  fn all_pending_approvals_are_listed_not_just_the_first() {
    let summaries = vec![
      "Kirim email ke wali siswa kelas 7".to_string(),
      "Hapus 12 file render lama di workspace".to_string(),
      format!("Unggah flyer ke Drive. {}", "Rinciannya panjang. ".repeat(20)),
    ];
    let out = approvals_text(&summaries, 2, true);
    assert!(out.detail.starts_with("Ada 3 permintaan konfirmasi menunggu Anda"));
    assert!(out.detail.contains("[1/3] Kirim email ke wali siswa kelas 7"));
    assert!(out.detail.contains("[2/3] Hapus 12 file render lama di workspace"));
    // Ringkasan ketiga melewati 120 karakter dan dulu dipotong senyap
    // di sana; sekarang utuh sampai kalimat terakhirnya.
    assert!(out.detail.contains(&format!("[3/3] {}", summaries[2].trim())));
    assert!(!out.detail.contains('…'));
    assert_eq!(
      out.summary.as_deref(),
      Some("Ada 3 permintaan konfirmasi menunggu Anda")
    );
    assert!(out.body.starts_with("Ada 3 permintaan konfirmasi menunggu Anda, salah satunya:"));

    // Satu persetujuan: tanpa nomor, tetap dengan kepalanya.
    let out = approvals_text(&summaries[..1], 2, true);
    assert_eq!(
      out.detail,
      "Perlu konfirmasi Anda\n\nKirim email ke wali siswa kelas 7"
    );
    assert_eq!(out.body, "Perlu konfirmasi Anda: Kirim email ke wali siswa kelas 7");
    // Jalur streaming sudah menyebutnya di judul.
    let out = approvals_text(&summaries[..1], 2, false);
    assert_eq!(out.body, "Kirim email ke wali siswa kelas 7");
    assert!(out.detail.starts_with("Perlu konfirmasi Anda"));
  }

  #[test]
  fn approval_fallback_never_shows_the_chinese_default() {
    for language in [0u8, 1, 2] {
      let out = approvals_text(&["Muse 请求授权确认".to_string()], language, true);
      assert!(!out.detail.contains("请求授权"), "{}", out.detail);
      assert!(!out.body.contains("请求授权"), "{}", out.body);
    }
    let out = approvals_text(&["".to_string()], 2, true);
    assert!(out.detail.contains("Perlu persetujuan atau informasi tambahan"));
  }

  #[test]
  fn short_and_fallback_notifications_still_have_a_detail() {
    let health = NotificationText::simple("Sesi Anda telah kedaluwarsa. Masuk lagi atau beralih ke akun lain.");
    assert_eq!(health.detail, health.body);
    assert!(!health.detail.is_empty());

    let activity = activity_text(2);
    assert_eq!(activity.body, "Ada aktivitas baru di chat ini");
    assert!(activity.detail.len() > activity.body.len() * 3);
    assert!(activity.detail.contains("tidak bisa dibaca"));
  }

  #[test]
  fn the_test_notification_proves_the_expanded_view_by_itself() {
    let out = test_text(2);
    assert!(out.detail.chars().count() > 600, "detail uji harus jelas melewati cuplikan lama");
    assert!(out.detail.contains("\n\n"), "berparagraf, seperti pesan sungguhan");
    assert!(out.detail.contains("[1/3]") && out.detail.contains("[3/3]"));
    assert!(out.detail.contains("Baris terakhir detail uji"));
    assert!(utf16_len(&out.detail) <= DETAIL_MAX_UTF16_UNITS);
    assert!(out.body.contains("Buka notifikasi ini"));
    // Ketiga bahasa sama-sama punya detail panjangnya; Mandarin
    // memang jauh lebih padat per karakter.
    assert!(test_text(0).detail.chars().count() > 250);
    for language in [0u8, 1, 2] {
      assert!(test_text(language).detail.chars().count() > 600);
    }
  }

  #[test]
  fn cleaning_keeps_paragraphs_but_drops_blank_runs() {
    assert_eq!(
      clean_detail_text("\r\nSatu  \r\n\r\n\r\n\r\nDua\n\n\n"),
      "Satu\n\nDua"
    );
    assert_eq!(clean_detail_text("   \n \n"), "");
  }

  #[test]
  fn allocation_gives_short_items_exactly_what_they_need() {
    assert_eq!(allocate(&[10, 10, 10], 30), vec![10, 10, 10]);
    let alloc = allocate(&[1_000, 10, 10], 120);
    assert_eq!(alloc, vec![100, 10, 10]);
    assert!(allocate(&[500, 500], 100).iter().sum::<usize>() <= 100);
    assert_eq!(allocate(&[5], 0), vec![0]);
  }
}
