#!/usr/bin/env node
// Pemeriksa anti-Mandarin Ant Multi AI (audit 2026-12-24).
//
// Aturan Kakak sejak 2026-12-13: semua teks tampil Bahasa Indonesia,
// bila susah Bahasa Inggris, TIDAK BOLEH Mandarin tampil.
//
// Audit lama (2026-12-13) hanya menghitung cakupan tabel terjemahan,
// sehingga lolos: (1) field backend yang dirender mentah tanpa tBackend
// (kartu izin: judul terjemahan, isi/tombol Mandarin), (2) templat
// prompt grup yang dikategorikan "internal" padahal terkirim sebagai
// pesan terlihat di riwayat Muse, (3) mode bahasa zh-CN yang masih
// bisa dipilih/diwarisi, (4) fallback t() yang mengembalikan sumber
// Mandarin untuk kunci yang hilang di kedua tabel.
//
// Skrip ini memeriksa permukaan tampilnya, bukan cuma tabelnya:
//   1. Nilai locale id/en dan backend exact id/en bebas CJK.
//   2. Semua kunci literal t()/tHtml() di main.ts tercakup id/en.
//   3. Fallback i18n tidak mengembalikan sumber CJK (jaring pengaman).
//   4. Render mentah yang pernah bocor tetap terbungkus tBackend.
//   5. Templat prompt yang terkirim ke akun berbahasa Indonesia.
//   6. Bahasa zh-CN tidak bisa dipilih di frontend/Kotlin/Rust.
//   7. text() Kotlin tidak pernah mengembalikan argumen Mandarin.
//
// Pakai: node scripts/check-no-mandarin.mjs   (exit 1 bila ada bocor)

import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => readFileSync(join(root, rel), "utf8");
const CJK = /[㐀-䶿一-鿿豈-﫿]/;

let failures = 0;
const check = (name, ok, detail = "") => {
  console.log(`${ok ? "OK  " : "GAGAL"} ${name}${detail ? ` — ${detail}` : ""}`);
  if (!ok) failures += 1;
};

// --- 1. Tabel locale + backend exact bebas CJK pada nilainya ---------
function tableEntries(source, startMarker, endMarker) {
  const start = source.indexOf(startMarker);
  const end = source.indexOf(endMarker, start);
  const body = source.slice(start, end);
  const entries = new Map();
  for (const m of body.matchAll(/"((?:[^"\\]|\\.)*)"\s*:\s*"((?:[^"\\]|\\.)*)"/g)) {
    entries.set(JSON.parse(`"${m[1]}"`), JSON.parse(`"${m[2]}"`));
  }
  return entries;
}

const idTable = tableEntries(read("src/locales/id.ts"), "export const indonesian", "\n};");
const enTable = tableEntries(read("src/locales/en.ts"), "export const english", "\n};");
const i18n = read("src/i18n.ts");
const exactEn = tableEntries(i18n, "const BACKEND_EXACT_EN", "const BACKEND_PATTERN_RULES:");
const exactId = tableEntries(i18n, "const BACKEND_EXACT_ID", "const ID_MONTHS");

for (const [name, table] of [
  ["locale id", idTable],
  ["locale en", enTable],
  ["backend exact id", exactId],
  ["backend exact en", exactEn],
]) {
  const bad = [...table.values()].filter((v) => CJK.test(v));
  check(`nilai ${name} bebas CJK (${table.size} entri)`, bad.length === 0, bad.slice(0, 3).join(" | "));
}
const enMissingInId = [...enTable.keys()].filter((k) => !idTable.has(k));
check("semua kunci en ada di id", enMissingInId.length === 0, enMissingInId.slice(0, 3).join(" | "));

// --- 2. Kunci literal t()/tHtml() tercakup ---------------------------
const main = read("src/main.ts");
const literalKeys = new Set();
for (const m of main.matchAll(/\bt(?:Html)?\(\s*"((?:[^"\\]|\\.)*)"/g)) {
  literalKeys.add(JSON.parse(`"${m[1]}"`));
}
const uncovered = [...literalKeys].filter((k) => !idTable.has(k) && !enTable.has(k));
check(
  `kunci literal t()/tHtml() tercakup (${literalKeys.size} kunci unik)`,
  uncovered.length === 0,
  uncovered.slice(0, 5).join(" | "),
);

// --- 3. Fallback tidak mengembalikan sumber CJK -----------------------
check(
  "t()/tHtml() kunci hilang CJK masuk tBackend (bukan sumber Mandarin)",
  i18n.includes("CJK_RE.test(source) ? tBackend(source) : source") &&
    i18n.includes("CJK_RE.test(source) ? escapeHtml(tBackend(source)) : source"),
);
check(
  "tBackend punya jaring pengaman Inggris + cek ulang hasil pola",
  i18n.includes("fallbackEnglish") && i18n.includes("CJK_RE.test(known) ? fallbackEnglish(known) : known"),
);
check(
  "bahasa tersimpan lama dimigrasi ke id",
  i18n.includes('localStorage.setItem(LANGUAGE_STORAGE_KEY, "id")') &&
    !i18n.includes('saved === "zh-CN"'),
);

// --- 4. Render mentah yang pernah bocor tetap terbungkus -------------
const wrapped = [
  "tBackend(msg.pendingApproval.summary)",
  "tBackend(ap.summary)",
  "tBackend(opt.label)",
  "tBackend(msg.stageLabel)",
  "tBackend(localMcpSt.lastError)",
  "tBackend(m.imWechatQrStatus",
  "tBackend(n.sourceLabel)",
  "tBackend(nModal.sourceLabelDraft)",
];
for (const needle of wrapped) {
  check(`render terbungkus: ${needle}`, main.includes(needle));
}
check("tidak ada opsi Bahasa Mandarin di pemilih bahasa", !main.includes('value="zh-CN"'));

// --- 5. Templat prompt terkirim berbahasa Indonesia ------------------
const session = read("src-tauri/src/session_manager.rs");
for (const marker of [
  "[Penjelasan penanda estafet]",
  "[Pertanyaan saat ini]",
  "[Ringkasan percakapan sebelumnya]",
  "[Ketentuan tahap]",
  "Lihat dan proses lampiran yang saya unggah.",
]) {
  check(`penanda prompt Indonesia: ${marker}`, session.includes(marker));
}
for (const marker of ['"[接力标记说明]\\n', '"[当前问题]\\n', '"[上文纪要]\\n', '"请查看并处理我上传的附件。"']) {
  check(`templat Mandarin tidak dibuat lagi: ${marker}`, !session.includes(marker));
}
const orchestrator = read("src-tauri/src/group_orchestrator.rs");
check(
  "templat Komandan Indonesia",
  orchestrator.includes("Bertindaklah sebagai pengatur tugas") &&
    orchestrator.includes("Tujuan pengguna:"),
);
const noteAgent = read("src-tauri/src/note_agent.rs");
check(
  "templat catatan Indonesia",
  noteAgent.includes("[Protokol baca-tulis buku catatan]") &&
    noteAgent.includes("[Pertanyaan awal pengguna]"),
);
const storage = read("src-tauri/src/storage.rs");
check(
  "templat prompt bawaan Indonesia",
  storage.includes("Ringkas poin utama") && !storage.includes("总结核心要点"),
);

// --- 6/7. Kotlin + Rust: zh-CN tidak bisa dipilih --------------------
const kotlin = read(
  "src-tauri/plugins/account-session/android/src/main/java/id/bona/antmultiai/AccountSessionPlugin.kt",
);
check(
  "Kotlin text() tidak mengembalikan argumen Mandarin",
  kotlin.includes("if (language == \"id\") indonesian else english") &&
    !kotlin.includes('"zh-CN" -> chinese'),
);
check(
  "Kotlin zh lama dimigrasi ke id",
  kotlin.includes('lang == "zh" || lang.startsWith("zh-") -> "id"'),
);
const lib = read("src-tauri/src/lib.rs");
check(
  "Rust set_app_language memigrasi zh-CN ke id",
  lib.includes('let language = if language == "en" { "en" } else { "id" }'),
);
const notif = read("src-tauri/src/notification_text.rs");
check(
  "notifikasi: kode bahasa lama dinormalisasi ke Indonesia",
  notif.includes("fn norm_language") && notif.includes("approval_summary"),
);

console.log(failures === 0 ? "\nSemua pemeriksaan lolos." : `\n${failures} pemeriksaan GAGAL.`);
process.exit(failures === 0 ? 0 : 1);
