import { cpSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";

const source = new URL("../src-tauri/icons/android/", import.meta.url);
const destination = new URL("../src-tauri/gen/android/app/src/main/res/", import.meta.url);
const configPath = new URL("../src-tauri/tauri.conf.json", import.meta.url);
const { productName } = JSON.parse(readFileSync(configPath, "utf8"));
// Nama aplikasi Ant Multi AI dipakai untuk semua locale (default, id, zh).
const appLabel = (productName || "Ant Multi AI").replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");

cpSync(source, destination, { recursive: true });

const stringsPath = new URL("values/strings.xml", destination);
const strings = readFileSync(stringsPath, "utf8");
const replaceLabels = (xml, label) =>
  xml.replace(
    /(<string name="(?:app_name|main_activity_title)">)[^<]*(<\/string>)/g,
    (_match, openingTag, closingTag) => `${openingTag}"${label}"${closingTag}`,
  );

const defaultStrings = replaceLabels(strings, appLabel);
if (defaultStrings !== strings) {
  writeFileSync(stringsPath, defaultStrings);
}

for (const localeDir of ["values-zh/", "values-in/"]) {
  const dir = new URL(localeDir, destination);
  mkdirSync(dir, { recursive: true });
  const localeStringsPath = new URL("strings.xml", dir);
  writeFileSync(localeStringsPath, replaceLabels(strings, appLabel));
}
