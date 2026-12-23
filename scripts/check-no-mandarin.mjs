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
//   6. Bahasa zh-CN tidak bisa dipilih di frontend/Kotlin/Rust/Swift/ekstensi.
//   7. text()/trBg() tidak pernah mengembalikan argumen Mandarin.
//   8. Inventaris CJK seluruh berkas terlacak diklasifikasikan eksplisit.
//   9. Segmen pembentuk prompt/label/migrasi dan runtime i18n diuji.
//
// Pakai: node scripts/check-no-mandarin.mjs   (exit 1 bila ada bocor)

import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => readFileSync(join(root, rel), "utf8");
const CJK = /[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff]/g;
const hasCjk = (value) => /[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff]/.test(value);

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
  const bad = [...table.values()].filter((v) => hasCjk(v));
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
  "tBackend(st.stateLabel)",
  "tBackendContent(s.name)",
  "tBackendContent(s.description || s.content)",
  "localizeProviderShortName(prov)",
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
check("templat prompt bawaan Indonesia", storage.includes("Ringkas poin utama"));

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

// --- 8. Inventaris CJK seluruh sumber terlacak -----------------------
// Angka mentah tidak otomatis berarti bocor: kunci tabel terjemahan,
// parser penanda lama, selector halaman, komentar, dan fixture tes
// memang menyimpan Mandarin sebagai data pencocokan. Yang dilarang
// adalah teks yang tampil/terkirim; segmen pembentuknya diperiksa
// terpisah di bawah. Inventaris ini membuat sisa internal terlihat
// dan terklasifikasi, bukan disembunyikan.
function inventoryCategory(rel) {
  if (rel === "src/locales/id.ts" || rel === "src/locales/en.ts") return "kunci tabel locale";
  if (rel === "src/i18n.ts") return "kunci/pola backend i18n";
  if (rel.startsWith("src/")) return "frontend aplikasi";
  if (rel.startsWith("src-tauri/src/")) return "backend Rust";
  if (rel.includes("/android/") && rel.endsWith(".kt")) return "Kotlin Android";
  if (rel.includes("/ios/") && rel.endsWith(".swift")) return "Swift iOS";
  if (rel.startsWith("browser-extension/")) return "ekstensi peramban";
  if (rel.startsWith("sync-server")) return "server sinkronisasi";
  if (rel.startsWith("website/")) return "situs web (di luar APK)";
  if (rel.startsWith(".github/")) return "workflow CI";
  if (rel.startsWith("scripts/")) return "skrip";
  return "lainnya";
}
try {
  const tracked = execFileSync("git", ["ls-files", "-z"], { cwd: root, encoding: "utf8" })
    .split("\0")
    .filter(Boolean);
  const extra = "browser-extension/_locales/id/messages.json";
  if (existsSync(join(root, extra)) && !tracked.includes(extra)) tracked.push(extra);
  const totals = new Map();
  let totalChars = 0;
  let totalLines = 0;
  let totalFiles = 0;
  for (const rel of tracked) {
    let text;
    try {
      text = read(rel);
    } catch {
      continue; // berkas biner/terhapus dalam working tree
    }
    if (text.includes("\0")) continue; // biner: byte acak bukan teks CJK
    const chars = text.match(CJK)?.length ?? 0;
    if (!chars) continue;
    const lines = text.split("\n").filter((line) => hasCjk(line)).length;
    const cat = inventoryCategory(rel);
    const row = totals.get(cat) ?? { files: 0, lines: 0, chars: 0 };
    row.files += 1;
    row.lines += lines;
    row.chars += chars;
    totals.set(cat, row);
    totalChars += chars;
    totalLines += lines;
    totalFiles += 1;
  }
  console.log(
    `INFO inventaris CJK sumber: ${totalChars} karakter, ${totalLines} baris, ${totalFiles} berkas`,
  );
  for (const [cat, row] of [...totals.entries()].sort((a, b) => b[1].chars - a[1].chars)) {
    console.log(`INFO   ${cat}: ${row.chars} karakter, ${row.lines} baris, ${row.files} berkas`);
  }
  check("inventaris CJK terklasifikasi", totals.size > 0);
} catch (err) {
  check("inventaris CJK terklasifikasi", false, String(err));
}

// --- 9. Segmen pembentuk teks tampil/terkirim bebas CJK --------------
function segment(source, startMarker, endMarker) {
  const start = source.indexOf(startMarker);
  const end = start < 0 ? -1 : source.indexOf(endMarker, start);
  return start >= 0 && end > start ? source.slice(start, end) : "";
}
function checkSegment(name, source, startMarker, endMarker, allowed = []) {
  const body = segment(source, startMarker, endMarker);
  let cleaned = body;
  for (const token of allowed) cleaned = cleaned.split(token).join("");
  const badLines = cleaned
    .split("\n")
    .map((line) => line.trim())
    .filter((line) => hasCjk(line));
  check(
    `segmen bebas CJK: ${name}`,
    body.length > 0 && badLines.length === 0,
    badLines.slice(0, 3).join(" | "),
  );
}
const desktopTools = read("src-tauri/src/desktop_tools.rs");
const browserBridge = read("src-tauri/src/browser_bridge.rs");
const groupTransport = read("src-tauri/src/group_transport.rs");
const imChannel = read("src-tauri/src/im_channel.rs");
checkSegment("instruksi tahap grup", session, "fn stage_instruction_for_label", "fn format_safe_speaker_label");
checkSegment("prompt giliran grup semua mode", session, "async fn build_turn_prompt_for_member", "async fn cache_group_media_attachments");
checkSegment("alur tinjauan", session, "async fn run_group_review_pipeline", "fn run_group_a2a_chain");
checkSegment("estafet A2A", session, "fn run_group_a2a_chain", "async fn run_group_commander_pipeline");
checkSegment("komandan", session, "async fn run_group_commander_pipeline", "pub async fn get_browser_bridge_status");
checkSegment("prompt peran Cue", session, "fn format_cue_role_prompt", "async fn apply_remote_cue_agents");
checkSegment(
  "orkestrator komandan (parser slot lama dikecualikan)",
  orchestrator,
  "pub fn slot_label",
  "#[cfg(test)]",
  ["协作者"],
);
checkSegment("prompt kontrol desktop", desktopTools, "pub fn build_desktop_control_prompt", "pub fn parse_desktop_action_blocks");
checkSegment("ringkasan alat desktop", desktopTools, "pub fn summarize_tool_call", "pub fn normalized_to_screen_coord");
checkSegment("snapshot/chat/ReAct peramban", browserBridge, "fn format_snapshot_compact", "fn snapshot_to_attachments");
checkSegment("isi pengguna agen eksternal", groupTransport, "fn build_openai_user_content", "fn prune_old_screenshots");
checkSegment(
  "label mode IM (alias perintah lama dikecualikan)",
  imChannel,
  "pub fn parse_workflow_mode_arg",
  "pub fn resolve_im_group_mentions",
  ["并行", "并发问答", "并发", "协作评审", "评审", "ai互传接力", "互传", "接力", "指挥官统筹", "指挥官", "统筹"],
);
checkSegment("templat prompt bawaan", storage, "pub fn default_prompt_templates", "pub fn normalize_legacy_stage_label");
checkSegment("preset skill grup frontend", main, "const GROUP_SKILL_PRESETS", "const BRAIN_MODEL_PRESETS");

// Migrasi dan jalur lama yang pernah bocor harus tetap terpasang.
for (const [name, ok] of [
  ["retry/default memakai instruksi tahap, bukan label badge", (session.match(/stage_instruction_for_label\(stage_label\.as_deref\(\)\)/g) ?? []).length >= 2],
  ["ringkasan IM menormalisasi label tahap", session.includes("normalize_legacy_stage_label(&s)")],
  ["penanda prompt lama dibersihkan sebelum dikutip", session.includes("sanitize_legacy_prompt_markers") && storage.includes("pub fn sanitize_legacy_prompt_markers")],
  ["migrasi templat bawaan lama", storage.includes("pub fn migrate_legacy_builtin_template") && session.includes("migrate_legacy_builtin_template")],
  ["migrasi preset skill lama", storage.includes("pub fn migrate_legacy_skill_preset") && session.includes("migrate_legacy_skill_preset")],
  ["uji Rust semua mode/tahap ada", session.includes("group_prompts_all_modes_and_stages_are_free_of_mandarin")],
  ["uji Rust migrasi data lama ada", storage.includes("migrate_legacy_mandarin_labels_templates_and_presets_only")],
]) {
  check(name, ok);
}

// --- 10. Runtime i18n: label lama benar-benar keluar Indonesia -------
try {
  const esbuild = join(root, "node_modules/.bin/esbuild");
  const tmp = mkdtempSync(join(tmpdir(), "ant-no-mandarin-"));
  try {
    const bundle = join(tmp, "i18n.mjs");
    execFileSync(esbuild, [join(root, "src/i18n.ts"), "--bundle", "--format=esm", `--outfile=${bundle}`], {
      cwd: root,
      stdio: "pipe",
    });
    globalThis.localStorage = {
      getItem: () => "zh-CN",
      setItem: () => {},
    };
    globalThis.document = { documentElement: {}, title: "" };
    const runtime = await import(pathToFileURL(bundle).href);
    const labels = [
      "方案初稿", "交叉评审", "综合定稿", "指挥拆解", "指挥派单 · R1",
      "指挥汇总 · R2", "思考中…", "输入中…", "等待授权…",
      "Muse 请求授权确认", "允许一次", "本次任务允许", "拒绝",
      "极致简洁中文", "总结核心要点", "小豆",
    ];
    const bad = labels
      .map((label) => [label, runtime.tBackend(label)])
      .filter(([, out]) => hasCjk(out) || out === "Text unavailable");
    check(
      `runtime tBackend label lama (${labels.length} label)`,
      bad.length === 0,
      bad.map(([a, b]) => `${a} -> ${b}`).join(" | "),
    );
    const content = [
      "统一使用简体中文回复；直接给结论、关键依据和可执行方案，禁止客套和冗余铺垫。",
      "请用条理清晰的分点方式总结以上内容的核心结论、关键数据与待办事项：",
    ];
    const badContent = content
      .map((text) => runtime.tBackendContent(text))
      .filter((out) => hasCjk(out));
    check("runtime tBackendContent preset/templat lama", badContent.length === 0, badContent.join(" | "));
    check(
      "runtime fallback CJK tidak dikenal bebas CJK",
      !hasCjk(runtime.tBackend("完全未知的中文错误")),
    );
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
} catch (err) {
  check("runtime i18n dapat dijalankan", false, String(err));
}

// --- 11. Swift, ekstensi, tray, provider ------------------------------
const swift = read("src-tauri/plugins/account-session/ios/Sources/AccountSessionPlugin.swift");
check(
  "Swift tidak pernah mengembalikan argumen Mandarin",
  swift.includes('saved == "en" ? "en" : "id"') &&
    swift.includes("return english") &&
    swift.includes('self.language == "en" ? english : indonesian'),
);
const extManifest = read("browser-extension/manifest.json");
const extBackground = read("browser-extension/background.js");
const extSidepanel = read("browser-extension/sidepanel.js");
check(
  "ekstensi default Indonesia dan zh lama dimigrasi",
  extManifest.includes('"default_locale": "id"') &&
    extBackground.includes("return id || BG_ID[en] || en") &&
    extSidepanel.includes('saved?.diehao_panel_lang === "zh"'),
);
for (const rel of [
  "browser-extension/sidepanel.html",
  "browser-extension/takeover_overlay.js",
  "browser-extension/cdp_engine.js",
  "browser-extension/content_bridge.js",
]) {
  check(`ekstensi bebas CJK: ${rel}`, !hasCjk(read(rel)));
}
check(
  "tray awal Indonesia",
  lib.includes("Tampilkan / sembunyikan jendela") && lib.includes("Keluar dari Ant Multi AI"),
);
const providers = read("src-tauri/src/providers.rs");
check(
  "provider Xiaodou/status Indonesia",
  providers.includes("Xiaodou · Doubao") && !hasCjk(providers),
);

console.log(failures === 0 ? "\nSemua pemeriksaan lolos." : `\n${failures} pemeriksaan GAGAL.`);
process.exit(failures === 0 ? 0 : 1);
