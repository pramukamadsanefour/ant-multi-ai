#!/usr/bin/env node
// Penomoran rilis Ant Multi AI menurut aturan Kakak (20 Des 2026):
//
//   - Versi yang terlihat dua angka: 0.8, 0.9, 1.0, 1.1, ... 1.9, 2.0
//   - Angka tengah naik satu tiap rilis.
//   - Sesudah x.9 langsung (x+1).0 — tidak pernah ada x.10.
//
// Sumber kebenarannya tag rilis GitHub terakhir, bukan nomor run CI
// (skema lama 0.7.<run> membuat versi melompat mengikuti kegagalan CI).
// Rilis lama tiga angka seperti v0.7.13 dibaca dari dua angka pertamanya,
// jadi rilis berikutnya 0.8. Kalau rilis terakhir sudah menunjuk commit
// yang sama (rerun sesudah rilis terbit), versinya dipakai lagi, bukan
// dinaikkan dua kali untuk kode yang sama.
//
// Pakai: node scripts/next-release-version.mjs <tag-terakhir|-> [sama-commit]
// Contoh: v0.7.13 -> 0.8 ; v0.8 -> 0.9 ; v0.9 -> 1.0 ; v1.9 -> 2.0
//         v0.8 sama-commit -> 0.8 ; - -> 0.8 (belum ada rilis)

const tag = (process.argv[2] || "-").trim();
const sameCommit = process.argv[3] === "sama-commit";

function parse(raw) {
  const m = raw.replace(/^v/i, "").match(/^(\d+)\.(\d+)(?:\.\d+)?/);
  return m ? [Number(m[1]), Number(m[2])] : null;
}

const current = tag === "-" ? null : parse(tag);
if (tag !== "-" && !current) {
  console.error(`Tag rilis terakhir tidak dikenali: ${tag}`);
  process.exit(1);
}

let major, minor;
if (!current) {
  [major, minor] = [0, 8];
} else if (sameCommit) {
  [major, minor] = current;
} else if (current[1] >= 9) {
  [major, minor] = [current[0] + 1, 0];
} else {
  [major, minor] = [current[0], current[1] + 1];
}
console.log(`${major}.${minor}`);
