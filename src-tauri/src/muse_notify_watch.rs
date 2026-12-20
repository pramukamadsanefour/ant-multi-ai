//! Logika murni deteksi notifikasi per akun Muse.
//!
//! Modul ini sengaja tidak tahu apa-apa soal jaringan, Tauri, atau
//! penyimpanan: pemantau di `session_manager` mengambil satu snapshot
//! (persetujuan tertunda + riwayat chat) per pemeriksaan, lalu menyerahkan
//! snapshot itu ke [`AccountNotifyState::observe`]. Semua keputusan yang
//! rawan salah — baseline senyap, beda "selesai" vs "pesan baru", gelembung
//! kemajuan yang belum final, duplikat jalur streaming, banjir pesan —
//! hidup di sini supaya bisa diuji tanpa akun sungguhan.
//!
//! Catatan bentuk data: `/chat/history` belum pernah kami lihat skemanya
//! secara utuh, jadi parser di bawah menerima variasi yang sudah dikenal
//! kode streaming (`chat_events`/`messages`/`items`, `event`+`payload`,
//! `display_text`/`content` string maupun larik bagian teks) dan mengabaikan
//! entri yang tidak dikenalinya, bukan gagal.

use crate::protocol_muse::history_entry_role;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet, VecDeque};

/// Batas kunci pesan yang diingat per akun. Riwayat yang diambil hanya
/// ekornya (≤30 entri), jadi 300 jauh lebih dari cukup; batas ini cuma
/// menjaga proses yang hidup berhari-hari tidak menumpuk tanpa henti.
const MAX_REMEMBERED_MESSAGE_KEYS: usize = 300;
/// Sama untuk id persetujuan yang sudah dinotif.
const MAX_REMEMBERED_APPROVAL_IDS: usize = 200;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryRole {
  User,
  Assistant,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryMessage {
  /// Kunci dedupe yang stabil: id dari server bila ada, kalau tidak sidik
  /// jari isi (lihat [`parse_history_messages`]).
  pub key: String,
  pub role: HistoryRole,
  pub text: String,
  pub has_media: bool,
}

/// Status kegiatan agen bila riwayat menyertakan event `agent.status`.
/// `None` berarti riwayat tidak membawanya (kasus yang kami duga paling
/// umum), dan deteksi jatuh ke aturan "satu pemeriksaan senyap".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentActivity {
  Working,
  Idle,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HistorySnapshot {
  pub messages: Vec<HistoryMessage>,
  pub activity: Option<AgentActivity>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingApproval {
  pub approval_id: String,
  pub summary: String,
}

/// Konteks satu pemeriksaan yang hanya diketahui pemanggil.
#[derive(Debug, Clone, Default)]
pub struct ObserveContext {
  /// Chat akun ini sedang di depan mata pengguna (Activity WebView-nya
  /// resumed). Activity terbuka tapi aplikasi di latar BUKAN ini.
  pub viewing: bool,
  /// Giliran protokol lewat aplikasi (chat langsung native / grup) sedang
  /// jalan sekarang untuk akun ini.
  pub streaming_now: bool,
  /// Giliran protokol lewat aplikasi sempat jalan sejak pemeriksaan
  /// sebelumnya, walau sekarang sudah selesai. Jalur streaming sudah
  /// menotif hasilnya sendiri, jadi riwayatnya jangan dinotif ulang.
  pub streaming_since_last_check: bool,
  /// Id persetujuan yang sudah ditampilkan jalur streaming (pesan
  /// `WaitingApproval` di store), yang notifikasinya juga sudah jalan.
  pub surfaced_approval_ids: HashSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotifyEvent {
  /// Persetujuan tertunda yang belum pernah dinotif. Beberapa sekaligus
  /// tetap satu event.
  ApprovalsNeeded {
    count: usize,
    first_summary: String,
  },
  /// Balasan atas pesan pengguna sudah mengendap.
  TurnFinished {
    message_count: usize,
    last_text: String,
    last_has_media: bool,
  },
  /// Pesan asisten tanpa pesan pengguna di antaranya (proaktif, jadwal,
  /// atau giliran dari perangkat lain yang awalnya tidak teramati).
  NewMessages {
    message_count: usize,
    last_text: String,
    last_has_media: bool,
  },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObserveOutcome {
  pub events: Vec<NotifyEvent>,
  /// Ada kumpulan pesan yang menunggu mengendap: periksa lagi lebih cepat
  /// daripada interval normal, supaya notifikasi "selesai" tidak telat
  /// satu interval penuh.
  pub wants_quick_recheck: bool,
}

/// Pemeriksaan senyap berturut-turut yang boleh menahan kumpulan pesan
/// karena status agen terbaca "bekerja". Riwayat bisa menyimpan
/// `agent.status` lama tanpa status idle sesudahnya; tanpa batas ini
/// kumpulan itu tertahan selamanya dan akunnya senyap total.
const MAX_QUIET_CHECKS_WHILE_WORKING: u32 = 3;
/// Sama untuk persetujuan tertunda: persetujuan basi di server tidak
/// boleh membungkam kabar pesan untuk selamanya.
const MAX_QUIET_CHECKS_WITH_APPROVALS: u32 = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingBatch {
  /// Pemeriksaan senyap berturut-turut sejak pesan terakhir kumpulan ini.
  quiet_checks: u32,
  /// `true` bila kumpulan ini dimulai saat kami sedang menunggu balasan
  /// atas pesan pengguna. Ditentukan sekali di pesan pertama; gelembung
  /// berikutnya dalam giliran yang sama tidak mengubahnya.
  answers_user_turn: bool,
  message_count: usize,
  last_text: String,
  last_has_media: bool,
}

#[derive(Debug, Default)]
pub struct AccountNotifyState {
  baselined: bool,
  seen_message_keys: HashSet<String>,
  seen_message_order: VecDeque<String>,
  notified_approval_ids: HashSet<String>,
  notified_approval_order: VecDeque<String>,
  /// Persetujuan yang pertama kali terlihat saat giliran streaming jalan.
  /// Ditahan satu pemeriksaan: jalur streaming biasanya menampilkannya
  /// (dan menotifnya) dalam hitungan detik, jadi menotif sekarang juga
  /// hampir pasti dobel. Kalau pemeriksaan berikutnya persetujuan itu
  /// masih tertunda dan belum ditampilkan di mana pun, barulah dinotif.
  deferred_approval_ids: HashSet<String>,
  /// Pesan pengguna terakhir belum dijawab asisten, sejauh yang teramati.
  awaiting_reply: bool,
  pending_batch: Option<PendingBatch>,
  /// Pemeriksaan berikutnya harus senyap karena giliran streaming belum
  /// selesai saat terakhir terlihat — gelembung finalnya bisa baru masuk
  /// riwayat setelah streaming berakhir.
  rebaseline_next_check: bool,
}

impl AccountNotifyState {
  pub fn new() -> Self {
    Self::default()
  }

  fn remember_message(&mut self, key: &str) {
    if self.seen_message_keys.insert(key.to_string()) {
      self.seen_message_order.push_back(key.to_string());
      while self.seen_message_order.len() > MAX_REMEMBERED_MESSAGE_KEYS {
        if let Some(old) = self.seen_message_order.pop_front() {
          self.seen_message_keys.remove(&old);
        }
      }
    }
  }

  fn remember_approval(&mut self, id: &str) {
    if self.notified_approval_ids.insert(id.to_string()) {
      self.notified_approval_order.push_back(id.to_string());
      while self.notified_approval_order.len() > MAX_REMEMBERED_APPROVAL_IDS {
        if let Some(old) = self.notified_approval_order.pop_front() {
          self.notified_approval_ids.remove(&old);
        }
      }
    }
  }

  /// Terapkan satu snapshot dan kembalikan notifikasi yang layak dikirim.
  ///
  /// Urutan aturannya penting:
  /// 1. Pemeriksaan pertama untuk pesan selalu baseline senyap (jangan
  ///    membanjiri pengguna dengan riwayat lama), tapi persetujuan yang
  ///    sudah tertunda tetap dinotif sekali — itu memang sedang menunggu.
  /// 2. Giliran streaming lewat aplikasi menelan perubahan riwayat secara
  ///    senyap, termasuk satu pemeriksaan sesudahnya.
  /// 3. Chat yang sedang dilihat ditandai terlihat tanpa notifikasi.
  /// 4. Pesan asisten baru ditahan sampai mengendap: satu pemeriksaan
  ///    tanpa pesan baru, atau status agen yang eksplisit idle. Satu
  ///    giliran Muse menghasilkan beberapa gelembung (kemajuan, lalu
  ///    final), dan menotif gelembung pertama sebagai "selesai" adalah
  ///    kebohongan yang paling mudah terjadi di fitur ini. Persetujuan
  ///    yang tertunda juga menahan kumpulan, karena gilirannya jelas
  ///    belum selesai — ia terblokir menunggu pengguna.
  pub fn observe(
    &mut self,
    history: &HistorySnapshot,
    approvals: &[PendingApproval],
    ctx: &ObserveContext,
  ) -> ObserveOutcome {
    let mut events = Vec::new();

    // --- Pesan -----------------------------------------------------------
    // Riwayat kosong tidak mengubah apa-apa: akun baru memang kosong, tapi
    // respons kosong sesaat dari akun yang ramai tidak boleh menggeser
    // baseline lalu membuat seluruh riwayat terlihat baru.
    let history_usable = !history.messages.is_empty();
    let silent = !self.baselined
      || ctx.streaming_now
      || ctx.streaming_since_last_check
      || self.rebaseline_next_check;
    if history_usable {
      self.rebaseline_next_check = ctx.streaming_now;
    } else if ctx.streaming_now {
      self.rebaseline_next_check = true;
    }

    let mut saw_new_assistant = false;
    if !history_usable {
      // Kumpulan yang menunggu juga tidak boleh dianggap mengendap oleh
      // pemeriksaan yang tidak melihat riwayat sama sekali.
      saw_new_assistant = self.pending_batch.is_some();
    } else if silent {
      // Baseline / rebaseline: catat semuanya, buang kumpulan yang
      // menunggu (isinya sudah tercakup snapshot ini), lalu turunkan
      // "sedang menunggu balasan" dari pesan terakhir yang dikenal.
      self.pending_batch = None;
      for msg in &history.messages {
        self.remember_message(&msg.key);
      }
      if let Some(last) = history.messages.last() {
        self.awaiting_reply = last.role == HistoryRole::User;
      }
      self.baselined = true;
    } else {
      for msg in &history.messages {
        if self.seen_message_keys.contains(&msg.key) {
          continue;
        }
        self.remember_message(&msg.key);
        match msg.role {
          HistoryRole::User => {
            // Pengguna bicara lagi. Kumpulan asisten yang belum sempat
            // dinotif sekarang sudah basi — pengguna jelas sudah melihat
            // chat-nya (di sini atau di perangkat lain) untuk membalas.
            self.pending_batch = None;
            self.awaiting_reply = true;
          }
          HistoryRole::Assistant => {
            saw_new_assistant = true;
            if ctx.viewing {
              // Sedang di depan mata: cukup ditandai terlihat.
              self.pending_batch = None;
              self.awaiting_reply = false;
              continue;
            }
            match &mut self.pending_batch {
              Some(batch) => {
                batch.message_count += 1;
                batch.quiet_checks = 0;
                batch.last_text = msg.text.clone();
                batch.last_has_media = msg.has_media;
              }
              None => {
                self.pending_batch = Some(PendingBatch {
                  quiet_checks: 0,
                  answers_user_turn: self.awaiting_reply,
                  message_count: 1,
                  last_text: msg.text.clone(),
                  last_has_media: msg.has_media,
                });
              }
            }
          }
        }
      }
      if ctx.viewing {
        // Kumpulan dari pemeriksaan sebelumnya juga sudah terlihat.
        self.pending_batch = None;
      }
    }

    if history_usable && !saw_new_assistant {
      if let Some(batch) = &mut self.pending_batch {
        batch.quiet_checks = batch.quiet_checks.saturating_add(1);
      }
    }
    let quiet_checks = self.pending_batch.as_ref().map_or(0, |b| b.quiet_checks);
    let settled = match history.activity {
      Some(AgentActivity::Idle) => true,
      // Status "bekerja" hanya menunda, tidak membungkam: riwayat bisa
      // menyimpan status lama tanpa idle sesudahnya.
      Some(AgentActivity::Working) => quiet_checks >= MAX_QUIET_CHECKS_WHILE_WORKING,
      None => !saw_new_assistant,
    };
    if settled && (approvals.is_empty() || quiet_checks >= MAX_QUIET_CHECKS_WITH_APPROVALS) {
      if let Some(batch) = self.pending_batch.take() {
        self.awaiting_reply = false;
        events.push(if batch.answers_user_turn {
          NotifyEvent::TurnFinished {
            message_count: batch.message_count,
            last_text: batch.last_text,
            last_has_media: batch.last_has_media,
          }
        } else {
          NotifyEvent::NewMessages {
            message_count: batch.message_count,
            last_text: batch.last_text,
            last_has_media: batch.last_has_media,
          }
        });
      }
    }

    // --- Persetujuan -----------------------------------------------------
    // Yang sudah ditampilkan jalur streaming dianggap sudah dinotif,
    // supaya tidak muncul lagi setelah pesan store-nya berubah status.
    for id in &ctx.surfaced_approval_ids {
      self.remember_approval(id);
      self.deferred_approval_ids.remove(id);
    }
    let mut fresh: Vec<&PendingApproval> = Vec::new();
    for approval in approvals {
      let id = approval.approval_id.trim();
      if id.is_empty() || self.notified_approval_ids.contains(id) {
        continue;
      }
      if ctx.viewing {
        // Kartu persetujuannya sedang di depan mata. Jangan ditandai
        // sudah dinotif: kalau pengguna pergi tanpa memutuskan,
        // pemeriksaan berikutnya masih harus mengingatkan.
        continue;
      }
      if ctx.streaming_now && self.deferred_approval_ids.insert(id.to_string()) {
        continue;
      }
      fresh.push(approval);
    }
    if let Some(first) = fresh.first() {
      let count = fresh.len();
      let first_summary = first.summary.clone();
      for approval in fresh {
        self.remember_approval(approval.approval_id.trim());
        self.deferred_approval_ids.remove(approval.approval_id.trim());
      }
      events.push(NotifyEvent::ApprovalsNeeded {
        count,
        first_summary,
      });
    }
    // Persetujuan yang sudah tidak tertunda tidak perlu diingat sebagai
    // tertahan; yang sudah dinotif tetap diingat supaya tidak berulang.
    let pending_ids: HashSet<&str> = approvals
      .iter()
      .map(|a| a.approval_id.trim())
      .collect();
    self
      .deferred_approval_ids
      .retain(|id| pending_ids.contains(id.as_str()));

    ObserveOutcome {
      wants_quick_recheck: self.pending_batch.is_some(),
      events,
    }
  }
}

// --- Parsing riwayat -------------------------------------------------------

fn history_entries(hist_val: &Value) -> Vec<&Value> {
  let root = hist_val.get("data").unwrap_or(hist_val);
  root
    .get("chat_events")
    .or_else(|| root.get("messages"))
    .or_else(|| root.get("items"))
    .or_else(|| root.get("events"))
    .and_then(|v| v.as_array())
    .or_else(|| hist_val.as_array())
    .map(|arr| arr.iter().collect())
    .unwrap_or_default()
}

fn entry_text(entry: &Value) -> String {
  let payload = entry.get("payload").unwrap_or(entry);
  for container in [entry, payload] {
    for key in ["display_text", "content", "text", "body", "markdown", "items", "parts"] {
      match container.get(key) {
        Some(Value::String(s)) if !s.trim().is_empty() => return s.trim().to_string(),
        Some(Value::Array(parts)) => {
          let joined = parts
            .iter()
            .filter_map(|p| {
              let kind = p.get("type").and_then(|v| v.as_str()).unwrap_or("");
              if kind.is_empty() || kind == "text" {
                p.get("text").and_then(|v| v.as_str())
              } else {
                None
              }
            })
            .collect::<Vec<_>>()
            .join("\n");
          if !joined.trim().is_empty() {
            return joined.trim().to_string();
          }
        }
        _ => {}
      }
    }
  }
  String::new()
}

fn entry_has_media(entry: &Value) -> bool {
  let payload = entry.get("payload").unwrap_or(entry);
  [entry, payload].iter().any(|container| {
    ["resources", "images", "files", "attachments", "media"]
      .iter()
      .any(|key| {
        container
          .get(key)
          .and_then(|v| v.as_array())
          .is_some_and(|arr| !arr.is_empty())
      })
  })
}

fn entry_server_id(entry: &Value) -> Option<String> {
  let payload = entry.get("payload").unwrap_or(entry);
  // `reply_to_message_id` sengaja tidak dipakai: itu id pesan lain.
  for container in [entry, payload] {
    for key in ["message_id", "node_id", "id"] {
      if let Some(id) = container
        .get(key)
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
      {
        return Some(id.to_string());
      }
    }
  }
  None
}

fn entry_timestamp(entry: &Value) -> String {
  let payload = entry.get("payload").unwrap_or(entry);
  for container in [entry, payload] {
    for key in [
      "created_at",
      "createdAt",
      "created_at_ms",
      "timestamp",
      "ts",
      "time",
    ] {
      match container.get(key) {
        Some(Value::String(s)) if !s.trim().is_empty() => return s.trim().to_string(),
        Some(Value::Number(n)) => return n.to_string(),
        _ => {}
      }
    }
  }
  String::new()
}

fn is_subagent_entry(entry: &Value) -> bool {
  let payload = entry.get("payload").unwrap_or(entry);
  [entry, payload].iter().any(|container| {
    ["stream_lane", "transcript_surface"].iter().any(|key| {
      container
        .get(key)
        .and_then(|v| v.as_str())
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("subagent"))
    })
  })
}

fn entry_activity(entry: &Value) -> Option<AgentActivity> {
  let name = entry
    .get("event")
    .or_else(|| entry.get("type"))
    .and_then(|v| v.as_str())
    .unwrap_or("")
    .trim()
    .to_ascii_lowercase();
  if name != "agent.status" || is_subagent_entry(entry) {
    return None;
  }
  let payload = entry.get("payload").unwrap_or(entry);
  let code = payload
    .get("activity_code")
    .or_else(|| payload.get("status"))
    .or_else(|| payload.get("state"))
    .or_else(|| payload.get("phase"))
    .or_else(|| payload.get("activity"))
    .and_then(|v| v.as_str())
    .map(|s| s.trim().to_ascii_lowercase())
    .unwrap_or_default();
  if code.is_empty() {
    return None;
  }
  Some(
    if matches!(
      code.as_str(),
      "idle"
        | "ready"
        | "done"
        | "completed"
        | "finished"
        | "stopped"
        | "error"
        | "failed"
        | "available"
        | "standby"
        | "online"
        | "sleeping"
        | "waiting_for_user"
        | "waiting_input"
    ) {
      AgentActivity::Idle
    } else {
      AgentActivity::Working
    },
  )
}

/// Ubah respons `/chat/history` jadi pesan pengguna/asisten berurutan.
///
/// Kunci dedupe memakai id server bila ada. Tanpa id, sidik jari SHA-256
/// dari peran + stempel waktu (bila ada) + isi, ditambah nomor urut
/// kemunculan isi yang sama persis dalam snapshot ini. Kelemahan yang
/// diterima: dua pesan berisi sama persis tanpa id dan tanpa stempel waktu
/// bisa tertukar saat jendela riwayat bergeser — paling buruk satu
/// notifikasi terlewat atau terulang, dan server yang kami kenal memang
/// mengirim `message_id`.
pub fn parse_history_snapshot(hist_val: &Value) -> HistorySnapshot {
  let mut messages = Vec::new();
  let mut activity = None;
  let mut fingerprint_counts: HashMap<String, usize> = HashMap::new();
  for entry in history_entries(hist_val) {
    if let Some(found) = entry_activity(entry) {
      activity = Some(found);
      continue;
    }
    if is_subagent_entry(entry) {
      continue;
    }
    let role = match history_entry_role(entry).as_str() {
      "user" | "human" => HistoryRole::User,
      "assistant" | "agent" | "model" => HistoryRole::Assistant,
      _ => continue,
    };
    let text = entry_text(entry);
    let has_media = entry_has_media(entry);
    if text.is_empty() && !has_media {
      // Gelembung kosong (mis. penanda panggilan alat) bukan pesan yang
      // layak dinotif, dan menghitungnya hanya mengacaukan "mengendap".
      continue;
    }
    let key = match entry_server_id(entry) {
      Some(id) => format!("id:{id}"),
      None => {
        let mut hasher = Sha256::new();
        hasher.update(match role {
          HistoryRole::User => b"user".as_slice(),
          HistoryRole::Assistant => b"assistant".as_slice(),
        });
        hasher.update(b"\0");
        hasher.update(entry_timestamp(entry).as_bytes());
        hasher.update(b"\0");
        hasher.update(text.as_bytes());
        hasher.update(if has_media { b"\0media".as_slice() } else { b"".as_slice() });
        let digest: String = hasher
          .finalize()
          .iter()
          .map(|b| format!("{b:02x}"))
          .collect();
        let occurrence = fingerprint_counts.entry(digest.clone()).or_insert(0);
        let key = format!("fp:{digest}#{occurrence}");
        *occurrence += 1;
        key
      }
    };
    messages.push(HistoryMessage {
      key,
      role,
      text,
      has_media,
    });
  }
  HistorySnapshot { messages, activity }
}

/// Ringkasan bentuk respons riwayat untuk panel diagnosis: hanya nama
/// kunci, nama event, dan hitungan — tidak pernah isi pesan, cookie,
/// atau token. Inilah yang membuat parser yang meleset kelihatan dari
/// tangkapan layar, bukan senyap.
pub fn history_shape_summary(hist_val: &Value) -> String {
  let root = hist_val.get("data").unwrap_or(hist_val);
  let root_keys: Vec<String> = root
    .as_object()
    .map(|o| o.keys().take(12).cloned().collect())
    .unwrap_or_else(|| vec![if hist_val.is_array() { "[larik]".into() } else { "[bukan objek]".into() }]);
  let entries = history_entries(hist_val);
  let mut events: Vec<String> = Vec::new();
  let mut entry_keys: Vec<String> = Vec::new();
  for entry in entries.iter().take(40) {
    let name = entry.get("event").or_else(|| entry.get("type")).or_else(|| entry.get("role"))
      .and_then(|v| v.as_str()).unwrap_or("?").chars().take(40).collect::<String>();
    if !events.contains(&name) && events.len() < 10 { events.push(name); }
    if let Some(obj) = entry.as_object() {
      for k in obj.keys() {
        if !entry_keys.contains(k) && entry_keys.len() < 14 { entry_keys.push(k.clone()); }
      }
    }
    if let Some(obj) = entry.get("payload").and_then(|v| v.as_object()) {
      for k in obj.keys() {
        let k = format!("payload.{k}");
        if !entry_keys.contains(&k) && entry_keys.len() < 20 { entry_keys.push(k); }
      }
    }
  }
  format!("kunci akar: {}; {} entri; event: {}; kunci entri: {}",
    root_keys.join(", "), entries.len(),
    if events.is_empty() { "-".into() } else { events.join(", ") },
    if entry_keys.is_empty() { "-".into() } else { entry_keys.join(", ") })
}

#[cfg(test)]
mod tests {
  use super::*;

  fn user(key: &str, text: &str) -> HistoryMessage {
    HistoryMessage {
      key: format!("id:{key}"),
      role: HistoryRole::User,
      text: text.to_string(),
      has_media: false,
    }
  }

  fn bot(key: &str, text: &str) -> HistoryMessage {
    HistoryMessage {
      key: format!("id:{key}"),
      role: HistoryRole::Assistant,
      text: text.to_string(),
      has_media: false,
    }
  }

  fn hist(messages: Vec<HistoryMessage>) -> HistorySnapshot {
    HistorySnapshot {
      messages,
      activity: None,
    }
  }

  fn approval(id: &str, summary: &str) -> PendingApproval {
    PendingApproval {
      approval_id: id.to_string(),
      summary: summary.to_string(),
    }
  }

  fn ctx() -> ObserveContext {
    ObserveContext::default()
  }

  #[test]
  fn first_check_is_a_silent_baseline_but_pending_approvals_still_notify() {
    let mut state = AccountNotifyState::new();
    let out = state.observe(
      &hist(vec![user("u1", "halo"), bot("a1", "halo juga")]),
      &[approval("ap1", "Kirim email")],
      &ctx(),
    );
    assert_eq!(
      out.events,
      vec![NotifyEvent::ApprovalsNeeded {
        count: 1,
        first_summary: "Kirim email".to_string(),
      }]
    );
    // Pemeriksaan berikutnya dengan isi sama: tidak ada apa-apa lagi.
    let out = state.observe(
      &hist(vec![user("u1", "halo"), bot("a1", "halo juga")]),
      &[approval("ap1", "Kirim email")],
      &ctx(),
    );
    assert!(out.events.is_empty());
  }

  #[test]
  fn reply_to_the_user_waits_for_a_quiet_check_then_reports_finished_once() {
    let mut state = AccountNotifyState::new();
    state.observe(&hist(vec![bot("a0", "lama")]), &[], &ctx());

    // Pengguna mengirim tugas dari WebView, gelembung kemajuan muncul.
    let working = hist(vec![
      bot("a0", "lama"),
      user("u1", "buatkan flyer"),
      bot("a1", "Bona mulai ya"),
    ]);
    let out = state.observe(&working, &[], &ctx());
    assert!(out.events.is_empty(), "gelembung kemajuan bukan selesai");
    assert!(out.wants_quick_recheck);

    // Gelembung final menyusul; masih ditahan karena baru saja berubah.
    let done = hist(vec![
      bot("a0", "lama"),
      user("u1", "buatkan flyer"),
      bot("a1", "Bona mulai ya"),
      bot("a2", "Flyernya jadi"),
    ]);
    let out = state.observe(&done, &[], &ctx());
    assert!(out.events.is_empty());

    // Satu pemeriksaan senyap: satu notifikasi ringkas untuk dua pesan.
    let out = state.observe(&done, &[], &ctx());
    assert_eq!(
      out.events,
      vec![NotifyEvent::TurnFinished {
        message_count: 2,
        last_text: "Flyernya jadi".to_string(),
        last_has_media: false,
      }]
    );
    assert!(!out.wants_quick_recheck);
    assert!(state.observe(&done, &[], &ctx()).events.is_empty());
  }

  #[test]
  fn baseline_ending_with_the_user_means_the_next_reply_is_a_finish() {
    // Kasus utama Kakak: tugas dikirim, aplikasi ditutup-dibuka lagi,
    // baseline melihat pesan pengguna sebagai yang terakhir.
    let mut state = AccountNotifyState::new();
    state.observe(&hist(vec![user("u1", "kerjakan ya")]), &[], &ctx());
    let done = hist(vec![user("u1", "kerjakan ya"), bot("a1", "sudah")]);
    state.observe(&done, &[], &ctx());
    let out = state.observe(&done, &[], &ctx());
    assert!(matches!(
      out.events.as_slice(),
      [NotifyEvent::TurnFinished { .. }]
    ));
  }

  #[test]
  fn proactive_messages_without_a_user_turn_are_new_messages() {
    let mut state = AccountNotifyState::new();
    state.observe(&hist(vec![user("u1", "hai"), bot("a1", "hai")]), &[], &ctx());
    let later = hist(vec![
      user("u1", "hai"),
      bot("a1", "hai"),
      bot("a2", "Pengingat: besok semifinal"),
    ]);
    state.observe(&later, &[], &ctx());
    let out = state.observe(&later, &[], &ctx());
    assert_eq!(
      out.events,
      vec![NotifyEvent::NewMessages {
        message_count: 1,
        last_text: "Pengingat: besok semifinal".to_string(),
        last_has_media: false,
      }]
    );
  }

  #[test]
  fn a_flood_of_messages_becomes_one_notification() {
    let mut state = AccountNotifyState::new();
    state.observe(&hist(vec![bot("a0", "lama")]), &[], &ctx());
    let flood: Vec<_> = std::iter::once(bot("a0", "lama"))
      .chain((1..=9).map(|i| bot(&format!("a{i}"), &format!("pesan {i}"))))
      .collect();
    state.observe(&hist(flood.clone()), &[], &ctx());
    let out = state.observe(&hist(flood), &[], &ctx());
    assert_eq!(out.events.len(), 1);
    assert!(matches!(
      &out.events[0],
      NotifyEvent::NewMessages { message_count: 9, last_text, .. } if last_text == "pesan 9"
    ));
  }

  #[test]
  fn approvals_dedupe_and_coalesce() {
    let mut state = AccountNotifyState::new();
    state.observe(&hist(vec![]), &[], &ctx());
    let out = state.observe(
      &hist(vec![]),
      &[approval("ap1", "Satu"), approval("ap2", "Dua")],
      &ctx(),
    );
    assert_eq!(
      out.events,
      vec![NotifyEvent::ApprovalsNeeded {
        count: 2,
        first_summary: "Satu".to_string(),
      }]
    );
    // Masih tertunda: jangan diulang. Yang baru saja yang dinotif.
    let out = state.observe(
      &hist(vec![]),
      &[
        approval("ap1", "Satu"),
        approval("ap2", "Dua"),
        approval("ap3", "Tiga"),
      ],
      &ctx(),
    );
    assert_eq!(
      out.events,
      vec![NotifyEvent::ApprovalsNeeded {
        count: 1,
        first_summary: "Tiga".to_string(),
      }]
    );
  }

  #[test]
  fn a_pending_approval_holds_the_finished_notification() {
    let mut state = AccountNotifyState::new();
    state.observe(&hist(vec![user("u1", "kirim emailnya")]), &[], &ctx());
    let blocked = hist(vec![
      user("u1", "kirim emailnya"),
      bot("a1", "Siap kirim, perlu izin dulu"),
    ]);
    let pending = [approval("ap1", "Kirim email")];
    let out = state.observe(&blocked, &pending, &ctx());
    assert!(matches!(
      out.events.as_slice(),
      [NotifyEvent::ApprovalsNeeded { .. }]
    ));
    // Senyap tapi masih terblokir: giliran belum selesai, jangan bilang selesai.
    let out = state.observe(&blocked, &pending, &ctx());
    assert!(out.events.is_empty());
    assert!(out.wants_quick_recheck);
    // Disetujui di tempat lain dan finalnya datang.
    let done = hist(vec![
      user("u1", "kirim emailnya"),
      bot("a1", "Siap kirim, perlu izin dulu"),
      bot("a2", "Email terkirim"),
    ]);
    state.observe(&done, &[], &ctx());
    let out = state.observe(&done, &[], &ctx());
    assert!(matches!(
      out.events.as_slice(),
      [NotifyEvent::TurnFinished { message_count: 2, .. }]
    ));
  }

  #[test]
  fn streaming_turns_rebaseline_silently_including_the_check_after() {
    let mut state = AccountNotifyState::new();
    state.observe(&hist(vec![bot("a0", "lama")]), &[], &ctx());

    // Chat langsung native jalan: riwayat berubah, tapi jalur streaming
    // yang menotif.
    let during = hist(vec![
      bot("a0", "lama"),
      user("u1", "hai"),
      bot("a1", "sedang berpikir"),
    ]);
    let mut streaming = ctx();
    streaming.streaming_now = true;
    assert!(state.observe(&during, &[], &streaming).events.is_empty());

    // Gelembung final masuk riwayat setelah streaming berakhir. Tanpa
    // rebaseline satu pemeriksaan lagi, ini akan dinotif dobel.
    let after = hist(vec![
      bot("a0", "lama"),
      user("u1", "hai"),
      bot("a1", "sedang berpikir"),
      bot("a2", "jawaban final"),
    ]);
    assert!(state.observe(&after, &[], &ctx()).events.is_empty());
    assert!(state.observe(&after, &[], &ctx()).events.is_empty());

    // Tapi pesan proaktif sesudahnya tetap tertangkap.
    let proactive = hist(vec![
      bot("a0", "lama"),
      user("u1", "hai"),
      bot("a1", "sedang berpikir"),
      bot("a2", "jawaban final"),
      bot("a3", "oh iya, satu lagi"),
    ]);
    state.observe(&proactive, &[], &ctx());
    let out = state.observe(&proactive, &[], &ctx());
    assert!(matches!(
      out.events.as_slice(),
      [NotifyEvent::NewMessages { .. }]
    ));
  }

  #[test]
  fn a_streaming_turn_that_started_and_ended_between_checks_is_silent() {
    let mut state = AccountNotifyState::new();
    state.observe(&hist(vec![bot("a0", "lama")]), &[], &ctx());
    let after = hist(vec![
      bot("a0", "lama"),
      user("u1", "cepat"),
      bot("a1", "beres"),
    ]);
    let mut since = ctx();
    since.streaming_since_last_check = true;
    assert!(state.observe(&after, &[], &since).events.is_empty());
    assert!(state.observe(&after, &[], &ctx()).events.is_empty());
  }

  #[test]
  fn surfaced_approvals_are_not_renotified_and_streaming_ones_wait_one_check() {
    let mut state = AccountNotifyState::new();
    state.observe(&hist(vec![]), &[], &ctx());

    // Sudah tampil sebagai pesan WaitingApproval di chat langsung/grup.
    let mut surfaced = ctx();
    surfaced.surfaced_approval_ids.insert("ap1".to_string());
    let out = state.observe(&hist(vec![]), &[approval("ap1", "Satu")], &surfaced);
    assert!(out.events.is_empty());
    // Pesan store-nya berubah status, persetujuan masih tertunda di
    // server: tetap jangan dinotif ulang.
    let out = state.observe(&hist(vec![]), &[approval("ap1", "Satu")], &ctx());
    assert!(out.events.is_empty());

    // Muncul saat streaming jalan dan belum ditampilkan: tahan sekali,
    // karena jalur streaming biasanya mendahului kami.
    let mut streaming = ctx();
    streaming.streaming_now = true;
    let out = state.observe(&hist(vec![]), &[approval("ap2", "Dua")], &streaming);
    assert!(out.events.is_empty());
    // Masih tertunda dan tidak ditampilkan di mana pun: sekarang dinotif.
    let out = state.observe(&hist(vec![]), &[approval("ap2", "Dua")], &streaming);
    assert!(matches!(
      out.events.as_slice(),
      [NotifyEvent::ApprovalsNeeded { count: 1, .. }]
    ));
  }

  #[test]
  fn viewing_the_chat_marks_messages_seen_but_keeps_approvals_pending() {
    let mut state = AccountNotifyState::new();
    state.observe(&hist(vec![user("u1", "hai")]), &[], &ctx());
    let mut viewing = ctx();
    viewing.viewing = true;
    let seen = hist(vec![user("u1", "hai"), bot("a1", "halo")]);
    let out = state.observe(&seen, &[approval("ap1", "Izin")], &viewing);
    assert!(out.events.is_empty());
    // Pengguna pergi tanpa memutuskan: pesan yang sudah dilihat tidak
    // dinotif, persetujuan yang masih tertunda iya.
    let out = state.observe(&seen, &[approval("ap1", "Izin")], &ctx());
    assert_eq!(
      out.events,
      vec![NotifyEvent::ApprovalsNeeded {
        count: 1,
        first_summary: "Izin".to_string(),
      }]
    );
    assert!(state.observe(&seen, &[], &ctx()).events.is_empty());
  }

  #[test]
  fn a_new_user_message_drops_a_stale_pending_batch() {
    let mut state = AccountNotifyState::new();
    state.observe(&hist(vec![bot("a0", "lama")]), &[], &ctx());
    state.observe(
      &hist(vec![bot("a0", "lama"), bot("a1", "proaktif")]),
      &[],
      &ctx(),
    );
    // Pengguna membalas dari perangkat lain sebelum kumpulan mengendap.
    let replied = hist(vec![
      bot("a0", "lama"),
      bot("a1", "proaktif"),
      user("u1", "oke makasih"),
    ]);
    assert!(state.observe(&replied, &[], &ctx()).events.is_empty());
    assert!(state.observe(&replied, &[], &ctx()).events.is_empty());
  }

  #[test]
  fn explicit_activity_overrides_the_quiet_check_rule() {
    let mut state = AccountNotifyState::new();
    state.observe(&hist(vec![user("u1", "hai")]), &[], &ctx());
    // Idle eksplisit: tidak perlu menunggu pemeriksaan senyap.
    let idle = HistorySnapshot {
      messages: vec![user("u1", "hai"), bot("a1", "halo")],
      activity: Some(AgentActivity::Idle),
    };
    let out = state.observe(&idle, &[], &ctx());
    assert!(matches!(
      out.events.as_slice(),
      [NotifyEvent::TurnFinished { .. }]
    ));

    // Masih bekerja: pemeriksaan senyap pun tidak cukup.
    let mut state = AccountNotifyState::new();
    state.observe(&hist(vec![user("u1", "hai")]), &[], &ctx());
    let working = HistorySnapshot {
      messages: vec![user("u1", "hai"), bot("a1", "sebentar ya")],
      activity: Some(AgentActivity::Working),
    };
    assert!(state.observe(&working, &[], &ctx()).events.is_empty());
    assert!(state.observe(&working, &[], &ctx()).events.is_empty());
  }

  #[test]
  fn an_empty_history_response_never_moves_the_baseline() {
    let mut state = AccountNotifyState::new();
    // Akun baru yang masih kosong belum di-baseline, jadi riwayat pertama
    // yang muncul tetap senyap.
    assert!(state.observe(&hist(vec![]), &[], &ctx()).events.is_empty());
    let full = hist(vec![user("u1", "hai"), bot("a1", "halo")]);
    assert!(state.observe(&full, &[], &ctx()).events.is_empty());
    // Respons kosong sesaat di tengah jalan juga tidak membuat riwayat
    // lama terlihat baru, dan tidak mengendapkan kumpulan yang menunggu.
    let more = hist(vec![user("u1", "hai"), bot("a1", "halo"), bot("a2", "lagi")]);
    state.observe(&more, &[], &ctx());
    assert!(state.observe(&hist(vec![]), &[], &ctx()).events.is_empty());
    let out = state.observe(&more, &[], &ctx());
    assert!(matches!(
      out.events.as_slice(),
      [NotifyEvent::NewMessages { message_count: 1, .. }]
    ));
  }

  #[test]
  fn parser_reads_the_known_history_shapes_and_skips_noise() {
    let val = serde_json::json!({
      "chat_events": [
        { "event": "message.user", "payload": { "node_id": "u1", "content": "buatkan flyer" } },
        { "event": "tool.completed", "payload": { "text": "bukan pesan" } },
        { "event": "message.assistant", "payload": {
            "message_id": "a1", "stream_lane": "subagent", "display_text": "internal" } },
        { "event": "message.assistant", "payload": {
            "message_id": "a2", "display_text": "Flyernya jadi",
            "resources": [{ "kind": "image", "uri": "sandbox://workspace/f.png" }] } },
        { "event": "message.assistant", "payload": { "message_id": "a3", "display_text": "  " } },
        { "role": "assistant", "content": [
            { "type": "text", "text": "tanpa id" },
            { "type": "image", "text": "diabaikan" }
        ] },
        { "event": "agent.status", "payload": { "activity_code": "idle" } }
      ]
    });
    let snap = parse_history_snapshot(&val);
    assert_eq!(snap.activity, Some(AgentActivity::Idle));
    assert_eq!(snap.messages.len(), 3);
    assert_eq!(snap.messages[0].key, "id:u1");
    assert_eq!(snap.messages[0].role, HistoryRole::User);
    assert_eq!(snap.messages[1].key, "id:a2");
    assert!(snap.messages[1].has_media);
    assert_eq!(snap.messages[2].text, "tanpa id");
    assert!(snap.messages[2].key.starts_with("fp:"));

    // Sidik jari stabil antar-pemeriksaan, dan isi kembar tetap beda kunci.
    let again = parse_history_snapshot(&val);
    assert_eq!(again.messages[2].key, snap.messages[2].key);
    let twins = parse_history_snapshot(&serde_json::json!({
      "messages": [
        { "role": "assistant", "content": "siap" },
        { "role": "assistant", "content": "siap" }
      ]
    }));
    assert_ne!(twins.messages[0].key, twins.messages[1].key);
  }
  #[test]
  fn a_stale_working_status_only_delays_the_notification() {
    let mut state = AccountNotifyState::new();
    state.observe(&hist(vec![user("u1", "hai")]), &[], &ctx());
    let working = HistorySnapshot {
      messages: vec![user("u1", "hai"), bot("a1", "beres")],
      activity: Some(AgentActivity::Working),
    };
    // Status lama tanpa idle: ditunda beberapa pemeriksaan senyap,
    // lalu tetap dikabarkan, bukan senyap selamanya.
    let mut fired = None;
    for i in 0..6 {
      let out = state.observe(&working, &[], &ctx());
      if !out.events.is_empty() { fired = Some((i, out.events)); break; }
    }
    let (i, events) = fired.expect("kumpulan tidak boleh tertahan selamanya");
    assert!(i >= 2, "tetap menunggu mengendap dulu");
    assert!(matches!(events.as_slice(), [NotifyEvent::TurnFinished { .. }]));
  }

  #[test]
  fn a_stale_pending_approval_does_not_silence_messages_forever() {
    let mut state = AccountNotifyState::new();
    state.observe(&hist(vec![bot("a0", "lama")]), &[], &ctx());
    let later = hist(vec![bot("a0", "lama"), bot("a1", "kabar baru")]);
    let pending = [approval("ap-basi", "Izin lama")];
    let mut saw_message_event = false;
    for _ in 0..12 {
      let out = state.observe(&later, &pending, &ctx());
      if out.events.iter().any(|e| matches!(e, NotifyEvent::NewMessages { .. })) {
        saw_message_event = true; break;
      }
    }
    assert!(saw_message_event);
  }

  #[test]
  fn parser_reads_items_and_shape_summary_has_no_content() {
    let val = serde_json::json!({"data": {"messages": [
      {"role":"user","items":[{"type":"text","text":"tugas rahasia"}]},
      {"role":"agent","id":"a1","body":"selesai rahasia"}
    ]}});
    let snap = parse_history_snapshot(&val);
    assert_eq!(snap.messages.len(), 2);
    let shape = history_shape_summary(&val);
    assert!(shape.contains("2 entri"));
    assert!(!shape.contains("rahasia"), "panel diagnosis tidak boleh memuat isi pesan: {shape}");
  }
}
