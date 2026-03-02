#!/usr/bin/env node
import fs from "fs";
import path from "path";
import readline from "readline";

function printHelp() {
  console.log(`Extract EFTA IDs and DOJ links from a JSONL changes log.

Usage:
  node scripts/extract_efta_links_from_jsonl.js <path-to-log.jsonl>
  node scripts/extract_efta_links_from_jsonl.js --all-changes [--changes-dir <dir>]

Output:
  Reddit-compatible markdown table with DOJ link on FILENAME

Notes:
  - Expects JSONL objects with dataset/fileID (or eftaId) fields.
  - EFTA IDs are normalized to EFTA + 8-digit zero-padded numeric suffix.
  - Uses latest entry per dataset + file ID across all processed files.
`);
}

function parseDatasetNumber(datasetValue) {
  if (typeof datasetValue === "number" && Number.isInteger(datasetValue)) {
    return datasetValue > 0 ? datasetValue : null;
  }
  const text = String(datasetValue || "").trim();
  if (!text) return null;

  const volMatch = text.match(/^VOL0*(\d+)$/i);
  if (volMatch) {
    const n = Number.parseInt(volMatch[1], 10);
    return Number.isInteger(n) && n > 0 ? n : null;
  }

  const plainMatch = text.match(/^0*(\d+)$/);
  if (plainMatch) {
    const n = Number.parseInt(plainMatch[1], 10);
    return Number.isInteger(n) && n > 0 ? n : null;
  }

  return null;
}

function normalizeFileId(value) {
  const raw = String(value || "").trim();
  if (!raw) return "";
  const base = raw.replace(/\.pdf$/i, "").toUpperCase();
  const m = base.match(/^EFTA(\d+)$/);
  if (!m) return base;
  return `EFTA${m[1].padStart(8, "0")}`;
}

function buildDojFileUrl(datasetNum, fileId) {
  return `https://www.justice.gov/epstein/files/DataSet%20${datasetNum}/${encodeURIComponent(fileId)}.pdf`;
}

function parseBooleanLike(value) {
  if (typeof value === "boolean") return value;
  const text = String(value ?? "")
    .trim()
    .toLowerCase();
  if (text === "true") return true;
  if (text === "false") return false;
  return null;
}

function classifyDeletedChange(changes) {
  if (!Array.isArray(changes)) return null;
  const deletedChange = changes.find((c) => c && c.field === "deleted");
  if (!deletedChange) return null;

  const from = parseBooleanLike(deletedChange.from);
  const to = parseBooleanLike(deletedChange.to);
  if (to === true) return "DELETED";
  if (to === false) return "RESTORED";
  if (from === true) return "RESTORED";
  if (from === false) return "DELETED";
  return null;
}

function readAlteredValue(changes) {
  if (!Array.isArray(changes)) return null;
  const alteredChange = changes.find((c) => c && c.field === "altered");
  if (!alteredChange) return null;
  const to = parseBooleanLike(alteredChange.to);
  if (to !== null) return to;
  return parseBooleanLike(alteredChange.from);
}

async function listJsonlFiles(dirPath) {
  const entries = await fs.promises.readdir(dirPath, { withFileTypes: true });
  const files = entries
    .filter((entry) => entry.isFile() && entry.name.toLowerCase().endsWith(".jsonl"))
    .map((entry) => path.join(dirPath, entry.name))
    .sort((a, b) => a.localeCompare(b));
  return files;
}

async function existsDir(dirPath) {
  try {
    const stat = await fs.promises.stat(dirPath);
    return stat.isDirectory();
  } catch {
    return false;
  }
}

async function findAllChangesDir(preferredDir) {
  const candidates = [
    path.resolve(preferredDir),
    path.resolve("scraped_data", "hosting_check", "changes"),
    path.resolve("out", "changes"),
  ];

  for (const dir of candidates) {
    if (!(await existsDir(dir))) continue;
    const files = await listJsonlFiles(dir).catch(() => []);
    if (files.length > 0) {
      return dir;
    }
  }

  for (const dir of candidates) {
    if (await existsDir(dir)) return dir;
  }

  return path.resolve(preferredDir);
}

function getChangesDirCandidates(preferredDir) {
  return [
    path.resolve(preferredDir),
    path.resolve("scraped_data", "hosting_check", "changes"),
    path.resolve("out", "changes"),
  ];
}

async function main() {
  const argv = process.argv.slice(2);
  if (argv.length === 0 || argv.includes("--help") || argv.includes("-h")) {
    printHelp();
    process.exit(argv.length === 0 ? 1 : 0);
  }

  let allChanges = false;
  let changesDir = "changes";
  const positional = [];

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--all-changes") {
      allChanges = true;
      continue;
    }
    if (arg === "--changes-dir") {
      const value = argv[i + 1];
      if (!value) throw new Error("Missing value for --changes-dir");
      changesDir = value;
      i += 1;
      continue;
    }
    positional.push(arg);
  }

  if (allChanges && positional.length > 0) {
    throw new Error("Do not pass a file path when using --all-changes");
  }
  if (!allChanges && positional.length !== 1) {
    throw new Error("Provide one JSONL file path or use --all-changes");
  }

  const resolvedChangesDir = allChanges
    ? await findAllChangesDir(changesDir)
    : "";

  let inputFiles;
  if (allChanges) {
    if (await existsDir(resolvedChangesDir)) {
      inputFiles = await listJsonlFiles(resolvedChangesDir);
    } else {
      inputFiles = [];
    }
  } else {
    inputFiles = [path.resolve(positional[0])];
  }

  if (inputFiles.length === 0) {
    const lookedIn = getChangesDirCandidates(changesDir).join(", ");
    throw new Error(
      allChanges
        ? `No .jsonl files found. Looked in: ${lookedIn}. Try --changes-dir <dir>.`
        : `Input file not found: ${path.resolve(positional[0])}`,
    );
  }

  const latestByKey = new Map();
  for (const inputPath of inputFiles) {
    if (!fs.existsSync(inputPath)) {
      throw new Error(`Input file not found: ${inputPath}`);
    }

    const rl = readline.createInterface({
      input: fs.createReadStream(inputPath, { encoding: "utf8" }),
      crlfDelay: Infinity,
    });

    for await (const rawLine of rl) {
      const line = String(rawLine || "").trim();
      if (!line) continue;

      let parsed;
      try {
        parsed = JSON.parse(line);
      } catch {
        continue;
      }

      const datasetNum = parseDatasetNumber(parsed?.dataset);
      const fileId = normalizeFileId(parsed?.fileID || parsed?.eftaId);
      if (!datasetNum || !fileId) continue;

      const key = `${datasetNum}\t${fileId}`;
      const link = buildDojFileUrl(datasetNum, fileId);
      const previous = latestByKey.get(key);
      const parsedState = classifyDeletedChange(parsed?.changes);
      const parsedAlteredValue = readAlteredValue(parsed?.changes);
      const state =
        parsedState || (previous ? previous.state : "RESTORED");
      const alteredValue =
        parsedAlteredValue !== null
          ? parsedAlteredValue
          : previous
            ? previous.alteredValue
            : false;
      const alteredText = alteredValue ? "true" : "false";
      latestByKey.set(key, {
        datasetNum,
        fileId,
        link,
        state,
        alteredValue,
        alteredText,
      });
    }
  }

  const rows = Array.from(latestByKey.values()).sort((a, b) => {
    if (a.datasetNum !== b.datasetNum) return a.datasetNum - b.datasetNum;
    return a.fileId.localeCompare(b.fileId);
  });

  console.log("| DATASET | FILENAME | STATUS | ALTERED |");
  console.log("|---|---|---|---|");
  for (const row of rows) {
    console.log(
      `| ${row.datasetNum} | [${row.fileId}](${row.link}) | ${row.state} | ${row.alteredText} |`,
    );
  }

  const restoredCount = rows.filter((row) => row.state === "RESTORED").length;
  const deletedCount = rows.filter((row) => row.state === "DELETED").length;

  console.log("");
  console.log("Summary");
  console.log(`- Total Files Changed: ${rows.length}`);
  console.log(`- RESTORED: ${restoredCount}`);
  console.log(`- DELETED: ${deletedCount}`);
}

main().catch((error) => {
  console.error(
    `Failed to extract EFTA links: ${
      error instanceof Error ? error.message : String(error)
    }`,
  );
  process.exit(1);
});
