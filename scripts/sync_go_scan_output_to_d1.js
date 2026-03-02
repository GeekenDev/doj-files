#!/usr/bin/env node
import { promises as fs } from "fs";
import path from "path";
import os from "os";
import { spawn } from "child_process";

const DEFAULT_OUTPUT_DIR = path.resolve("go-scan", "go-scan", "output");
const DEFAULT_BATCH_SIZE = 2000;
const DEFAULT_STATE_FILE = ".d1-sync-state.json";

function parseArgs(argv) {
  const opts = {
    outputDir: DEFAULT_OUTPUT_DIR,
    batchSize: Number.parseInt(
      process.env.FINAL_RESULTS_D1_BATCH_SIZE ?? String(DEFAULT_BATCH_SIZE),
      10,
    ),
    dbName:
      process.env.CLOUDFLARE_D1_DB ||
      process.env.CLOUDFLARE_D1_DATABASE_ID ||
      "",
    remote: true,
    dryRun: false,
    resync: false,
    wranglerBin: process.env.WRANGLER_BIN || "",
    stateFile: "",
    only: "",
  };

  const positional = [];
  for (let i = 2; i < argv.length; i += 1) {
    const arg = argv[i];

    if (arg === "--help" || arg === "-h") {
      opts.help = true;
      continue;
    }
    if (arg === "--output-dir") {
      opts.outputDir = mustValue(argv, ++i, arg);
      continue;
    }
    if (arg === "--db") {
      opts.dbName = mustValue(argv, ++i, arg);
      continue;
    }
    if (arg === "--batch-size") {
      const v = Number.parseInt(mustValue(argv, ++i, arg), 10);
      if (!Number.isInteger(v) || v < 1) {
        throw new Error(`Invalid --batch-size: ${v}`);
      }
      opts.batchSize = v;
      continue;
    }
    if (arg === "--wrangler-bin") {
      opts.wranglerBin = mustValue(argv, ++i, arg);
      continue;
    }
    if (arg === "--state-file") {
      opts.stateFile = mustValue(argv, ++i, arg);
      continue;
    }
    if (arg === "--only") {
      opts.only = mustValue(argv, ++i, arg);
      continue;
    }
    if (arg === "--local") {
      opts.remote = false;
      continue;
    }
    if (arg === "--remote") {
      opts.remote = true;
      continue;
    }
    if (arg === "--dry-run") {
      opts.dryRun = true;
      continue;
    }
    if (arg === "--resync") {
      opts.resync = true;
      continue;
    }
    positional.push(arg);
  }

  if (positional.length > 0 && !opts.dbName) {
    opts.dbName = positional[0];
  }
  if (!opts.stateFile) {
    opts.stateFile = path.join(opts.outputDir, DEFAULT_STATE_FILE);
  }
  return opts;
}

function mustValue(argv, idx, flag) {
  const value = argv[idx];
  if (!value) {
    throw new Error(`Missing value for ${flag}`);
  }
  return value;
}

function printHelp() {
  console.log(`Sync go-scan TSV output files to Cloudflare D1.

Usage:
  node scripts/sync_go_scan_output_to_d1.js --db <d1_db_name_or_id> [options]

Options:
  --output-dir <dir>      Directory with scan_results_*.tsv (default: go-scan/output)
  --db <name|id>          D1 DB name/id (or CLOUDFLARE_D1_DB / CLOUDFLARE_D1_DATABASE_ID)
  --batch-size <n>        UPDATE statements per wrangler execute call (default: 2000)
  --remote                Use remote D1 (default)
  --local                 Use local D1 via wrangler
  --state-file <path>     Sync checkpoint file (default: <output-dir>/.d1-sync-state.json)
  --only <filename>       Sync only one output TSV filename
  --dry-run               Parse and build SQL without executing wrangler
  --resync                Ignore checkpoint and resync all files
  --wrangler-bin <cmd>    Wrangler command override
  -h, --help              Show this help
`);
}

function sqlString(value) {
  if (value === null || value === undefined) return "NULL";
  return `'${String(value).replace(/'/g, "''")}'`;
}

function compactWhitespace(text) {
  return String(text || "")
    .trim()
    .replace(/\s+/g, " ");
}

function isHexSha256(value) {
  return /^[a-fA-F0-9]{64}$/.test(value);
}

function parseRunTimestamp(lines) {
  for (const line of lines) {
    if (!line.startsWith("#")) continue;
    const match = line.match(/^#\s*run_timestamp_utc=(.+)$/);
    if (!match) continue;
    const parsed = new Date(match[1].trim());
    if (!Number.isNaN(parsed.getTime())) {
      return parsed.toISOString();
    }
  }
  return new Date().toISOString();
}

function parseTSVLine(line) {
  const cols = line.split("\t");
  while (cols.length < 8) cols.push("");
  return {
    dataset: cols[0] || "",
    eftaNumber: cols[1] || "",
    requestUrl: cols[2] || "",
    responseStatus: cols[3] || "",
    httpStatus: cols[4] || "",
    contentType: cols[5] || "",
    sha256: cols[6] || "",
    error: cols.slice(7).join("\t") || "",
  };
}

function toD1UpdateRow(parsedRow, checkedAtIso) {
  const eftaId = compactWhitespace(parsedRow.eftaNumber).toUpperCase();
  if (!/^EFTA\d{8}$/.test(eftaId)) return null;

  const response = compactWhitespace(parsedRow.responseStatus).toLowerCase();
  if (response === "200 ok-pdf") {
    const sha = compactWhitespace(parsedRow.sha256).toLowerCase();
    return {
      timestamp: checkedAtIso,
      deleted: 0,
      sha256: isHexSha256(sha) ? sha : null,
      eftaId,
    };
  }
  if (response === "404 not-found") {
    return {
      timestamp: checkedAtIso,
      deleted: 1,
      sha256: null,
      eftaId,
    };
  }
  return null;
}

function buildD1UpdateSql(row) {
  const timestampSql = sqlString(row.timestamp);
  const shaSql = sqlString(row.sha256);
  const eftaSql = sqlString(row.eftaId);
  return `UPDATE FILES
SET last_checked = ${timestampSql},
    deleted = ${row.deleted},
    current_hash = ${shaSql},
    altered = CASE
      WHEN original_hash IS NOT NULL
        AND ${shaSql} IS NOT NULL
        AND LOWER(original_hash) = LOWER(${shaSql})
      THEN 0
      WHEN original_hash IS NOT NULL
        AND ${shaSql} IS NOT NULL
        AND LOWER(original_hash) <> LOWER(${shaSql})
      THEN 1
      ELSE altered
    END
WHERE efta_id = ${eftaSql};`;
}

async function runWrangler(wranglerArgs, wranglerBin) {
  const candidates = [];
  if (wranglerBin) {
    candidates.push(wranglerBin);
  } else {
    candidates.push(
      path.join(
        process.cwd(),
        "node_modules",
        ".bin",
        process.platform === "win32" ? "wrangler.cmd" : "wrangler",
      ),
    );
    candidates.push("wrangler");
    if (process.platform === "win32") {
      candidates.push("wrangler.cmd");
    }
  }

  let lastErr = null;
  for (const cmd of candidates) {
    try {
      await new Promise((resolve, reject) => {
        let child;
        if (process.platform === "win32") {
          // On Windows, run through cmd.exe for both .cmd and bare command forms.
          const commandLine = [cmd, ...wranglerArgs]
            .map((part) => quoteForCmd(part))
            .join(" ");
          child = spawn("cmd.exe", ["/d", "/s", "/c", commandLine], {
            stdio: "inherit",
          });
        } else {
          child = spawn(cmd, wranglerArgs, { stdio: "inherit" });
        }

        child.on("error", reject);
        child.on("exit", (code) => {
          if (code === 0) {
            resolve(undefined);
            return;
          }
          reject(new Error(`wrangler exited with code ${code}`));
        });
      });
      return;
    } catch (error) {
      lastErr = error;
      if (
        error &&
        typeof error === "object" &&
        (error.code === "ENOENT" || error.code === "EINVAL")
      ) {
        continue;
      }
      throw error;
    }
  }

  throw new Error(
    `Could not find wrangler executable. Tried: ${candidates.join(", ")}${
      lastErr && typeof lastErr === "object" && "code" in lastErr
        ? ` (${String(lastErr.code)})`
        : ""
    }`,
  );
}

function quoteForCmd(value) {
  const s = String(value);
  if (s.length === 0) return '""';
  if (!/[\s"]/g.test(s)) return s;
  return `"${s.replace(/"/g, '""')}"`;
}

async function execD1Batch({ dbName, remote, wranglerBin }, sqlStatements) {
  const tempPath = path.join(
    os.tmpdir(),
    `go-scan-d1-${process.pid}-${Date.now()}-${Math.random()
      .toString(36)
      .slice(2)}.sql`,
  );
  await fs.writeFile(tempPath, `${sqlStatements.join("\n")}\n`, "utf8");

  const args = [
    "d1",
    "execute",
    dbName,
    "--yes",
    remote ? "--remote" : "--local",
    "--file",
    tempPath,
  ];

  try {
    await runWrangler(args, wranglerBin);
  } finally {
    await fs.unlink(tempPath).catch(() => undefined);
  }
}

async function loadState(stateFile) {
  try {
    const raw = await fs.readFile(stateFile, "utf8");
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed.syncedFiles)) {
      return { syncedFiles: [] };
    }
    return {
      syncedFiles: parsed.syncedFiles.filter((v) => typeof v === "string"),
    };
  } catch (error) {
    if (error && typeof error === "object" && error.code === "ENOENT") {
      return { syncedFiles: [] };
    }
    throw error;
  }
}

async function saveState(stateFile, state) {
  await fs.mkdir(path.dirname(stateFile), { recursive: true });
  await fs.writeFile(stateFile, `${JSON.stringify(state, null, 2)}\n`, "utf8");
}

async function listScanOutputFiles(outputDir, onlyFilename) {
  let entries;
  try {
    entries = await fs.readdir(outputDir, { withFileTypes: true });
  } catch (error) {
    if (error && typeof error === "object" && error.code === "ENOENT") {
      return [];
    }
    throw error;
  }
  const files = entries
    .filter((entry) => entry.isFile())
    .map((entry) => entry.name)
    .filter((name) => /^scan_results_.*\.tsv$/i.test(name))
    .sort();

  if (!onlyFilename) return files;
  const match = files.find(
    (f) => f.toLowerCase() === onlyFilename.trim().toLowerCase(),
  );
  return match ? [match] : [];
}

async function parseSyncRowsFromFile(filePath) {
  const raw = await fs.readFile(filePath, "utf8");
  const lines = raw.split(/\r?\n/);
  const runTimestamp = parseRunTimestamp(lines);

  let sawHeader = false;
  const rows = [];
  let skipped = 0;
  for (const line of lines) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    if (trimmed.startsWith("#")) continue;
    if (
      !sawHeader &&
      trimmed.toLowerCase().startsWith("dataset\tefta_number\trequest_url")
    ) {
      sawHeader = true;
      continue;
    }
    const parsed = parseTSVLine(line);
    const row = toD1UpdateRow(parsed, runTimestamp);
    if (!row) {
      skipped += 1;
      continue;
    }
    rows.push(row);
  }
  return { rows, skipped };
}

async function main() {
  const opts = parseArgs(process.argv);
  if (opts.help) {
    printHelp();
    return;
  }
  if (!opts.dbName && !opts.dryRun) {
    throw new Error(
      "Missing D1 database name. Use --db <name|id> or set CLOUDFLARE_D1_DB/CLOUDFLARE_D1_DATABASE_ID.",
    );
  }

  const outputDir = path.resolve(opts.outputDir);
  const stateFile = path.resolve(opts.stateFile);

  const files = await listScanOutputFiles(outputDir, opts.only);
  if (files.length === 0) {
    console.log(`No scan output files found in ${outputDir}`);
    return;
  }

  const state = opts.resync ? { syncedFiles: [] } : await loadState(stateFile);
  const alreadySynced = new Set(state.syncedFiles);
  const pending = opts.resync
    ? files
    : files.filter((f) => !alreadySynced.has(f.toLowerCase()));

  if (pending.length === 0) {
    console.log("No new files to sync (checkpoint is up to date).");
    return;
  }

  console.log(
    `Sync start: files=${pending.length}, batchSize=${opts.batchSize}, mode=${
      opts.remote ? "remote" : "local"
    }, dryRun=${opts.dryRun}`,
  );

  const syncedNow = [];
  for (const filename of pending) {
    const fullPath = path.join(outputDir, filename);
    const { rows, skipped } = await parseSyncRowsFromFile(fullPath);
    console.log(
      `${filename}: parsed=${rows.length}, skipped_non_eligible=${skipped}`,
    );

    if (rows.length === 0) {
      syncedNow.push(filename);
      continue;
    }

    const sqlStatements = rows.map((row) => buildD1UpdateSql(row));
    if (opts.dryRun) {
      console.log(
        `${filename}: dry-run, would execute ${sqlStatements.length} UPDATE statements`,
      );
      syncedNow.push(filename);
      continue;
    }

    for (let i = 0; i < sqlStatements.length; i += opts.batchSize) {
      const batch = sqlStatements.slice(i, i + opts.batchSize);
      await execD1Batch(opts, batch);
      console.log(
        `${filename}: synced ${Math.min(i + batch.length, sqlStatements.length)}/${sqlStatements.length}`,
      );
    }
    syncedNow.push(filename);
  }

  if (!opts.resync) {
    const merged = new Set(state.syncedFiles.map((f) => f.toLowerCase()));
    for (const f of syncedNow) merged.add(f.toLowerCase());
    await saveState(stateFile, {
      syncedFiles: Array.from(merged).sort(),
      updatedAt: new Date().toISOString(),
    });
  } else {
    await saveState(stateFile, {
      syncedFiles: files.map((f) => f.toLowerCase()).sort(),
      updatedAt: new Date().toISOString(),
    });
  }

  console.log(`Sync complete. Files synced this run: ${syncedNow.length}`);
}

main().catch((error) => {
  console.error(
    `Fatal: ${error instanceof Error ? error.message : String(error)}`,
  );
  process.exit(1);
});
