import fs from "fs";
import path from "path";
import readline from "readline";

const ROOT = process.cwd();
const OPT_DIR = path.join(ROOT, "opt");
const OUTPUT_PATH = path.join(OPT_DIR, "files_import_postgres.sql");

function sqlText(value) {
  if (value === null || value === undefined || value === "") return "NULL";
  return `'${String(value).replace(/'/g, "''")}'`;
}

function normalizeDataset(volValue) {
  const m = String(volValue).trim().match(/^VOL0*(\d+)$/i);
  if (!m) return null;
  const dataset = Number.parseInt(m[1], 10);
  return Number.isInteger(dataset) ? dataset : null;
}

function extractBaseEftaId(filePathValue) {
  const normalized = String(filePathValue).replace(/\\/g, "/");
  const base = path.basename(normalized);
  const noExt = base.replace(/\.pdf$/i, "");
  return noExt || null;
}

function toUnixPath(filePathValue) {
  return String(filePathValue).replace(/\\/g, "/");
}

function buildInsertSql({ eftaId, parentEftaId, dataset, filePath, pageCount }) {
  return `INSERT INTO files (efta_id, parent_efta_id, dataset, file_path, page_count) VALUES (${sqlText(
    eftaId,
  )},${sqlText(parentEftaId)},${Number(dataset)},${sqlText(filePath)},${
    pageCount === null ? "NULL" : Number(pageCount)
  });`;
}

async function processOptFile(filePath, writeStream, counters) {
  const rl = readline.createInterface({
    input: fs.createReadStream(filePath, { encoding: "utf8" }),
    crlfDelay: Infinity,
  });

  for await (const rawLine of rl) {
    const line = rawLine.trim();
    if (!line) continue;

    const parts = line.split(",");
    if (parts.length < 3) {
      counters.skipped += 1;
      continue;
    }

    const eftaId = (parts[0] || "").trim();
    const dataset = normalizeDataset(parts[1] || "");
    const filePathValue = (parts[2] || "").trim();
    const unixFilePathValue = toUnixPath(filePathValue);
    const pageCountRaw = (parts[6] || "").trim();

    if (!eftaId || !dataset || !filePathValue) {
      counters.skipped += 1;
      continue;
    }

    const pathEftaId = extractBaseEftaId(filePathValue);
    const parentEftaId =
      pathEftaId && pathEftaId !== eftaId ? pathEftaId : null;

    const pageCount = pageCountRaw ? Number.parseInt(pageCountRaw, 10) : null;
    const safePageCount = Number.isInteger(pageCount) ? pageCount : null;

    writeStream.write(
      `${buildInsertSql({
        eftaId,
        parentEftaId,
        dataset,
        filePath: unixFilePathValue,
        pageCount: safePageCount,
      })}\n`,
    );

    counters.inserted += 1;
  }
}

async function main() {
  const writeStream = fs.createWriteStream(OUTPUT_PATH, { encoding: "utf8" });
  const counters = { inserted: 0, skipped: 0 };

  writeStream.write("BEGIN TRANSACTION;\n");
  writeStream.write("DROP TABLE IF EXISTS files;\n");
  writeStream.write(
      "CREATE TABLE files (\n" +
      "    efta_id text PRIMARY KEY,\n" +
      "    parent_efta_id text REFERENCES files (efta_id) ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED,\n" +
      "    dataset smallint NOT NULL CHECK (dataset > 0),\n" +
      "    file_path text NOT NULL,\n" +
      "    page_count integer CHECK (page_count IS NULL OR page_count > 0),\n" +
      "    hidden boolean NOT NULL DEFAULT false,\n" +
      "    deleted boolean NOT NULL DEFAULT false,\n" +
      "    last_checked timestamptz\n" +
      ");\n",
  );
  writeStream.write(
    "CREATE INDEX idx_files_parent_efta_id ON files (parent_efta_id);\n",
  );
  writeStream.write(
    "CREATE INDEX idx_files_dataset ON files (dataset);\n",
  );

  for (let datasetNum = 1; datasetNum <= 12; datasetNum += 1) {
    const vol = `VOL${String(datasetNum).padStart(5, "0")}`;
    const optPath = path.join(OPT_DIR, `${vol}.OPT`);
    if (!fs.existsSync(optPath)) {
      throw new Error(`Missing expected file: ${optPath}`);
    }
    await processOptFile(optPath, writeStream, counters);
  }

  writeStream.write("COMMIT;\n");
  writeStream.end();

  await new Promise((resolve, reject) => {
    writeStream.on("finish", resolve);
    writeStream.on("error", reject);
  });

  console.log(
    `Wrote ${OUTPUT_PATH} with ${counters.inserted} inserts (${counters.skipped} skipped lines).`,
  );
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
