import puppeteer from "puppeteer";
import type { Browser, Page } from "puppeteer";
import * as fs from "fs/promises";
import { createReadStream } from "fs";
import * as path from "path";
import * as readline from "readline";

interface MissingTask {
  datasetVol: string;
  datasetNum: number;
  filename: string;
  url: string;
}

interface CheckResult extends MissingTask {
  hosted: boolean | null;
  status: number | null;
  note: string;
  finalUrl: string;
}

interface FetchProbeResult {
  status: number | null;
  contentType: string;
  finalUrl: string;
  accessDenied: boolean;
  error: string | null;
}

const USER_AGENTS = [
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.0.0 Safari/537.36",
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36",
  "Mozilla/5.0 (Macintosh; Intel Mac OS X 13_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.0.0 Safari/537.36",
];

function randomInt(min: number, max: number): number {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

function datasetNumToVol(datasetNum: number): string {
  return `VOL${String(datasetNum).padStart(5, "0")}`;
}

function taskKey(datasetNum: number, filename: string): string {
  return `${datasetNum}\t${filename}`;
}

function serializeCheckpointResult(result: CheckResult): string {
  return [
    String(result.datasetNum),
    result.filename,
    String(result.hosted),
    String(result.status ?? "null"),
    result.note.replace(/\t+/g, " ").replace(/\r?\n/g, " "),
    (result.finalUrl || "").replace(/\t+/g, " ").replace(/\r?\n/g, " "),
  ].join("\t");
}

function parseCheckpointLine(line: string): CheckResult | null {
  if (!line || line.startsWith("#")) return null;
  const parts = line.split("\t");
  if (parts.length < 6) return null;

  const datasetNum = Number.parseInt(parts[0], 10);
  const filename = parts[1];
  if (!Number.isInteger(datasetNum) || datasetNum < 1 || !filename) return null;

  const hostedRaw = parts[2];
  const statusRaw = parts[3];
  const note = parts[4];
  const finalUrl = parts.slice(5).join("\t");

  const hosted =
    hostedRaw === "true" ? true : hostedRaw === "false" ? false : null;
  const status = statusRaw === "null" ? null : Number.parseInt(statusRaw, 10);

  return {
    datasetNum,
    datasetVol: datasetNumToVol(datasetNum),
    filename,
    url: `https://www.justice.gov/epstein/files/DataSet%20${datasetNum}/${encodeURIComponent(filename)}`,
    hosted,
    status: Number.isInteger(status) ? status : null,
    note,
    finalUrl,
  };
}

function isCompletedCheckpointResult(result: CheckResult): boolean {
  return result.hosted !== null && result.status !== null;
}

async function loadResumeCheckpoint(
  checkpointPath: string,
): Promise<{
  completed: Set<string>;
  results: CheckResult[];
  droppedLineCount: number;
}> {
  const completed = new Set<string>();
  const latestByKey = new Map<string, CheckResult>();
  let droppedLineCount = 0;

  try {
    await fs.access(checkpointPath);
  } catch {
    return { completed, results: [], droppedLineCount };
  }

  const rl = readline.createInterface({
    input: createReadStream(checkpointPath, { encoding: "utf8" }),
    crlfDelay: Infinity,
  });

  for await (const line of rl) {
    const trimmedLine = line.trim();
    const parsed = parseCheckpointLine(trimmedLine);
    if (!parsed) {
      if (trimmedLine && !trimmedLine.startsWith("#")) {
        droppedLineCount += 1;
      }
      continue;
    }
    const key = taskKey(parsed.datasetNum, parsed.filename);
    latestByKey.set(key, parsed);
  }

  const results: CheckResult[] = [];
  for (const result of latestByKey.values()) {
    if (!isCompletedCheckpointResult(result)) {
      droppedLineCount += 1;
      continue;
    }
    completed.add(taskKey(result.datasetNum, result.filename));
    results.push(result);
  }

  return { completed, results, droppedLineCount };
}

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

async function configurePageFingerprint(page: Page): Promise<void> {
  const userAgent = USER_AGENTS[randomInt(0, USER_AGENTS.length - 1)];
  await page.setUserAgent(userAgent).catch(() => undefined);
  await page
    .setViewport({
      width: randomInt(1366, 1920),
      height: randomInt(768, 1080),
      deviceScaleFactor: 1,
    })
    .catch(() => undefined);
  await page
    .setExtraHTTPHeaders({
      "accept-language": "en-US,en;q=0.9",
    })
    .catch(() => undefined);

  // Best-effort only: do not fail the run if CDP is momentarily saturated.
  await page
    .evaluateOnNewDocument(() => {
      Object.defineProperty(navigator, "webdriver", {
        get: () => false,
      });
      Object.defineProperty(navigator, "language", {
        get: () => "en-US",
      });
      Object.defineProperty(navigator, "languages", {
        get: () => ["en-US", "en"],
      });
      Object.defineProperty(navigator, "platform", {
        get: () => "Win32",
      });
    })
    .catch((error) => {
      console.warn(
        `Warning: failed to apply evaluateOnNewDocument fingerprint shim: ${error instanceof Error ? error.message : String(error)}`,
      );
    });
}

class PagePool {
  private pages: Page[] = [];
  private available: Page[] = [];
  private inUse = new Set<Page>();
  private waiting: ((page: Page) => void)[] = [];
  private readonly browser: Browser;
  private readonly poolSize: number;

  constructor(browser: Browser, poolSize: number) {
    this.browser = browser;
    this.poolSize = poolSize;
  }

  async initialize(): Promise<void> {
    for (let i = 0; i < this.poolSize; i++) {
      const page = await this.browser.newPage();
      page.setDefaultTimeout(30000);
      await configurePageFingerprint(page);
      this.pages.push(page);
      this.available.push(page);
    }
  }

  async acquire(): Promise<Page> {
    if (this.available.length > 0) {
      const page = this.available.pop()!;
      this.inUse.add(page);
      return page;
    }

    return new Promise((resolve) => {
      this.waiting.push((page) => {
        this.inUse.add(page);
        resolve(page);
      });
    });
  }

  release(page: Page): void {
    this.inUse.delete(page);
    if (this.waiting.length > 0) {
      const callback = this.waiting.shift()!;
      callback(page);
    } else {
      this.available.push(page);
    }
  }

  async cleanup(): Promise<void> {
    await Promise.all(this.pages.map((page) => page.close()));
    this.pages = [];
    this.available = [];
    this.inUse.clear();
  }
}

async function clickNotRobotButton(page: Page): Promise<boolean> {
  return page.evaluate(() => {
    const button = document.querySelector(
      'input[type="button"][value="I am not a robot"]',
    ) as HTMLInputElement | null;
    if (button) {
      button.click();
      return true;
    }
    return false;
  });
}

async function clickAgeYesButton(page: Page): Promise<boolean> {
  return page.evaluate(() => {
    const button = document.querySelector(
      "button#age-button-yes",
    ) as HTMLButtonElement | null;
    if (button) {
      button.click();
      return true;
    }
    return false;
  });
}

async function pageHasAccessDenied(page: Page): Promise<boolean> {
  return page
    .evaluate(() => {
      const text = (
        document.body?.innerText ||
        document.documentElement?.innerText ||
        ""
      ).toLowerCase();
      return text.includes("access denied");
    })
    .catch(() => false);
}

function classify200FromContentType(contentType: string): {
  hosted: boolean | null;
  note: string;
} {
  const normalized = (contentType || "").toLowerCase();
  if (normalized.includes("application/pdf")) {
    return { hosted: true, note: "ok-pdf" };
  }
  if (normalized.includes("text/html")) {
    return { hosted: null, note: "html-200" };
  }
  if (!normalized) {
    return { hosted: null, note: "ok-unknown-content-type" };
  }
  return { hosted: true, note: `ok-${normalized}` };
}

async function probeFileViaFetch(
  page: Page,
  url: string,
): Promise<FetchProbeResult> {
  return page.evaluate(async (targetUrl) => {
    const result: FetchProbeResult = {
      status: null,
      contentType: "",
      finalUrl: targetUrl,
      accessDenied: false,
      error: null,
    };

    try {
      const headResp = await fetch(targetUrl, {
        method: "HEAD",
        credentials: "include",
        redirect: "follow",
      });
      result.status = headResp.status;
      result.contentType = (
        headResp.headers.get("content-type") || ""
      ).toLowerCase();
      result.finalUrl = headResp.url || targetUrl;

      if (result.status === 404 || result.contentType.includes("text/html")) {
        const getResp = await fetch(targetUrl, {
          method: "GET",
          credentials: "include",
          redirect: "follow",
        });
        result.finalUrl = getResp.url || result.finalUrl;
        if (!result.contentType) {
          result.contentType = (
            getResp.headers.get("content-type") || ""
          ).toLowerCase();
        }
        const text = (await getResp.text()).toLowerCase();
        result.accessDenied = text.includes("access denied");
      }
    } catch (error) {
      result.error = error instanceof Error ? error.message : String(error);
    }

    return result;
  }, url);
}

async function checkHosted(
  task: MissingTask,
  page: Page,
): Promise<CheckResult> {
  const maxAttempts = 3;
  let lastStatus: number | null = null;
  let lastNote = "unknown";
  const datasetUrl = `https://www.justice.gov/epstein/doj-disclosures/data-set-${task.datasetNum}-files`;

  // Warm up session on the dataset listing page before checking the file URL.
  try {
    await page.goto(datasetUrl, {
      waitUntil: "domcontentloaded",
      timeout: 30000,
    });
    const clickedAge = await clickAgeYesButton(page).catch(() => false);
    if (clickedAge) {
      await sleep(3000);
    }
    await page
      .waitForSelector(".usa-pagination", { timeout: 10000 })
      .catch(async () => {
        const clicked = await clickNotRobotButton(page).catch(() => false);
        if (clicked) {
          await sleep(3000);
        }
      });
  } catch {
    // Continue to file check attempts even if warm-up fails.
  }

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      const clickedAge = await clickAgeYesButton(page).catch(() => false);
      if (clickedAge) {
        lastNote = "clicked-age-yes";
        await sleep(3000);
      }

      const probe = await probeFileViaFetch(page, task.url);
      if (probe.error) {
        lastNote = `fetch-error:${probe.error}`;
      }
      let status = probe.status;
      lastStatus = status;

      const clicked = await clickNotRobotButton(page).catch(() => false);
      if (clicked) {
        lastNote = "clicked-not-a-robot";
        await sleep(3000);
        continue;
      }

      if (status === 404) {
        const blocked = probe.accessDenied || (await pageHasAccessDenied(page));
        if (blocked) {
          return {
            ...task,
            hosted: null,
            status,
            note: "AKAMAI-BLOCKED",
            finalUrl: probe.finalUrl || page.url(),
          };
        }
        return {
          ...task,
          hosted: false,
          status,
          note: "not-found",
          finalUrl: probe.finalUrl || page.url(),
        };
      }

      if (status === 200) {
        const classified = classify200FromContentType(probe.contentType);
        return {
          ...task,
          hosted: classified.hosted,
          status,
          note: classified.note,
          finalUrl: probe.finalUrl || page.url(),
        };
      }

      if (status === 403) {
        lastNote = "forbidden";
      } else if (status === 429) {
        lastNote = "rate-limited";
      } else if (status === 503) {
        lastNote = "service-unavailable";
      } else {
        lastNote = `status-${status ?? "null"}`;
      }
    } catch (error) {
      lastNote = `error:${error instanceof Error ? error.message : String(error)}`;
    }

    await sleep(500 * attempt);
  }

  return {
    ...task,
    hosted: null,
    status: lastStatus,
    note: lastNote,
    finalUrl: page.url(),
  };
}

async function listMissingFiles(missingDir: string): Promise<string[]> {
  const entries = await fs.readdir(missingDir);
  return entries
    .filter((name) => /^VOL\d{5}_missing_from_latest_scrape\.txt$/i.test(name))
    .sort();
}

function parseDatasetInfo(filename: string): {
  datasetVol: string;
  datasetNum: number;
} {
  const match = filename.match(/^(VOL\d{5})_missing_from_latest_scrape\.txt$/i);
  if (!match) {
    throw new Error(`Unexpected missing file name: ${filename}`);
  }

  const datasetVol = match[1].toUpperCase();
  const datasetNum = Number.parseInt(datasetVol.replace(/^VOL0*/, ""), 10);
  if (!Number.isInteger(datasetNum) || datasetNum < 1) {
    throw new Error(`Invalid dataset number from ${filename}`);
  }

  return { datasetVol, datasetNum };
}

async function buildTasks(missingDir: string): Promise<MissingTask[]> {
  const files = await listMissingFiles(missingDir);
  const tasks: MissingTask[] = [];

  for (const file of files) {
    const { datasetVol, datasetNum } = parseDatasetInfo(file);
    const raw = await fs.readFile(path.join(missingDir, file), "utf8");
    const uniqueNames = Array.from(
      new Set(
        raw
          .split(/\r?\n/)
          .map((line) => line.trim())
          .filter((line) => line.length > 0),
      ),
    );

    for (const filename of uniqueNames) {
      tasks.push({
        datasetVol,
        datasetNum,
        filename,
        url: `https://www.justice.gov/epstein/files/DataSet%20${datasetNum}/${encodeURIComponent(filename)}`,
      });
    }
  }

  return tasks;
}

function parseDatasetFlag(raw: string): {
  datasetVol: string;
  datasetNum: number;
} {
  const trimmed = raw.trim();
  const volMatch = trimmed.match(/^VOL(\d{5})$/i);
  if (volMatch) {
    const datasetVol = `VOL${volMatch[1]}`;
    const datasetNum = Number.parseInt(volMatch[1], 10);
    return { datasetVol, datasetNum };
  }

  const numMatch = trimmed.match(/^\d+$/);
  if (numMatch) {
    const datasetNum = Number.parseInt(trimmed, 10);
    if (!Number.isInteger(datasetNum) || datasetNum < 1) {
      throw new Error(`Invalid dataset value: ${raw}`);
    }
    const datasetVol = `VOL${String(datasetNum).padStart(5, "0")}`;
    return { datasetVol, datasetNum };
  }

  throw new Error(
    `Invalid --dataset value "${raw}". Use a number (e.g. 9) or VOL format (e.g. VOL00009).`,
  );
}

function parseSkipDatasetsFlag(raw: string): Set<number> {
  const values = raw
    .split(",")
    .map((v) => v.trim())
    .filter((v) => v.length > 0);

  if (values.length === 0) {
    throw new Error("Missing value(s) for --skip-datasets");
  }

  const result = new Set<number>();
  for (const value of values) {
    const parsed = parseDatasetFlag(value);
    result.add(parsed.datasetNum);
  }
  return result;
}

async function writeOutputs(
  outDir: string,
  results: CheckResult[],
): Promise<void> {
  await fs.mkdir(outDir, { recursive: true });
  const byDataset = new Map<string, CheckResult[]>();

  for (const result of results) {
    const arr = byDataset.get(result.datasetVol) ?? [];
    arr.push(result);
    byDataset.set(result.datasetVol, arr);
  }

  const summary: Array<{
    dataset: string;
    checked: number;
    stillHosted: number;
    notHosted: number;
    unknown: number;
  }> = [];

  for (const [datasetVol, datasetResults] of Array.from(
    byDataset.entries(),
  ).sort()) {
    datasetResults.sort((a, b) => a.filename.localeCompare(b.filename));

    const hosted = datasetResults
      .filter((r) => r.hosted === true)
      .map((r) => r.filename);
    const notHosted = datasetResults
      .filter((r) => r.hosted === false)
      .map((r) => r.filename);
    const unknown = datasetResults.filter((r) => r.hosted === null);

    await fs.writeFile(
      path.join(outDir, `${datasetVol}_still_hosted.txt`),
      hosted.join("\n") + (hosted.length ? "\n" : ""),
      "utf8",
    );
    await fs.writeFile(
      path.join(outDir, `${datasetVol}_not_hosted.txt`),
      notHosted.join("\n") + (notHosted.length ? "\n" : ""),
      "utf8",
    );
    await fs.writeFile(
      path.join(outDir, `${datasetVol}_unknown.txt`),
      unknown
        .map(
          (r) =>
            `${r.filename}\tstatus=${r.status ?? "null"}\tnote=${r.note}\turl=${r.finalUrl}`,
        )
        .join("\n") + (unknown.length ? "\n" : ""),
      "utf8",
    );

    summary.push({
      dataset: datasetVol,
      checked: datasetResults.length,
      stillHosted: hosted.length,
      notHosted: notHosted.length,
      unknown: unknown.length,
    });
  }

  await fs.writeFile(
    path.join(outDir, "summary.json"),
    JSON.stringify(
      {
        timestamp: new Date().toISOString(),
        workerCount: 14,
        datasets: summary,
      },
      null,
      2,
    ),
    "utf8",
  );
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  const positional: string[] = [];
  let datasetFilter: { datasetVol: string; datasetNum: number } | null = null;
  let skipDatasets = new Set<number>();
  let resumeEnabled = true;
  let resumeFileArg: string | null = null;

  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    if (arg === "--headed") {
      continue;
    }
    if (arg === "--headless") {
      throw new Error(
        "--headless is not supported for this checker; run with a visible browser window.",
      );
    }
    if (arg === "--dataset") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --dataset");
      }
      datasetFilter = parseDatasetFlag(value);
      i += 1;
      continue;
    }
    if (arg === "--skip-datasets") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --skip-datasets");
      }
      skipDatasets = parseSkipDatasetsFlag(value);
      i += 1;
      continue;
    }
    if (arg === "--resume-file") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --resume-file");
      }
      resumeFileArg = value;
      i += 1;
      continue;
    }
    if (arg === "--no-resume") {
      resumeEnabled = false;
      continue;
    }
    positional.push(arg);
  }

  const missingDir = positional[0] ?? "scraped_data/missing_files";
  const outDir = positional[1] ?? "scraped_data/hosting_check";
  const workerCount = 14;
  const resumeFilePath = path.resolve(
    resumeFileArg ?? path.join(outDir, "hosting_check_resume.tsv"),
  );

  await fs.mkdir(outDir, { recursive: true });

  if (!resumeEnabled) {
    await fs.writeFile(
      resumeFilePath,
      "# dataset_num\tfilename\thosted\tstatus\tnote\tfinal_url\n",
      "utf8",
    );
  } else {
    await fs.appendFile(resumeFilePath, "");
  }

  const {
    completed: completedKeys,
    results: resumedResults,
    droppedLineCount: droppedResumeLineCount,
  } = resumeEnabled
    ? await loadResumeCheckpoint(resumeFilePath)
    : {
        completed: new Set<string>(),
        results: [] as CheckResult[],
        droppedLineCount: 0,
      };

  if (resumeEnabled && droppedResumeLineCount > 0) {
    const resumeHeader =
      "# dataset_num\tfilename\thosted\tstatus\tnote\tfinal_url\n";
    const resumeBody = resumedResults
      .map((result) => serializeCheckpointResult(result))
      .join("\n");
    await fs.writeFile(
      resumeFilePath,
      resumeHeader + (resumeBody.length > 0 ? `${resumeBody}\n` : ""),
      "utf8",
    );
    console.log(
      `Resume cleanup: removed ${droppedResumeLineCount} erroneous checkpoint rows from ${resumeFilePath}`,
    );
  }

  let tasks = await buildTasks(missingDir);
  if (datasetFilter) {
    tasks = tasks.filter(
      (task) => task.datasetNum === datasetFilter.datasetNum,
    );
  }
  if (skipDatasets.size > 0) {
    tasks = tasks.filter((task) => !skipDatasets.has(task.datasetNum));
  }
  if (resumeEnabled && completedKeys.size > 0) {
    tasks = tasks.filter(
      (task) => !completedKeys.has(taskKey(task.datasetNum, task.filename)),
    );
  }

  if (tasks.length === 0) {
    if (resumeEnabled && resumedResults.length > 0) {
      await writeOutputs(outDir, resumedResults);
      console.log(
        `No pending tasks. Rebuilt outputs from resume state: ${resumeFilePath}`,
      );
      return;
    }
    if (datasetFilter) {
      console.log(
        `No missing-file entries found in ${missingDir} for dataset ${datasetFilter.datasetVol}`,
      );
    } else {
      console.log(`No missing-file entries found in ${missingDir}`);
    }
    return;
  }

  const safeTs = new Date().toISOString().replace(/[:.]/g, "-");
  const liveLogPath = path.join(outDir, `hosting_check_live_${safeTs}.log`);
  await fs.writeFile(
    liveLogPath,
    [
      `# started_at=${new Date().toISOString()}`,
      "# timestamp\tworker\tdataset\tfilename\thosted\tstatus\tnote\turl",
    ].join("\n") + "\n",
    "utf8",
  );

  let logWriteChain: Promise<void> = Promise.resolve();
  async function appendLiveLog(line: string): Promise<void> {
    logWriteChain = logWriteChain.then(() =>
      fs.appendFile(liveLogPath, `${line}\n`, "utf8"),
    );
    await logWriteChain;
  }

  console.log(
    `Checking ${tasks.length} files with ${workerCount} workers${datasetFilter ? ` (dataset ${datasetFilter.datasetVol})` : ""}${
      skipDatasets.size > 0
        ? ` (skipping: ${Array.from(skipDatasets)
            .sort((a, b) => a - b)
            .join(",")})`
        : ""
    }...`,
  );
  if (resumeEnabled) {
    console.log(
      `Resume enabled: ${completedKeys.size} completed loaded from ${resumeFilePath}`,
    );
  } else {
    console.log(
      `Resume disabled: starting fresh checkpoint at ${resumeFilePath}`,
    );
  }
  console.log(`Live log: ${liveLogPath}`);

  const browser = await puppeteer.launch({
    headless: false,
    protocolTimeout: 240000,
    executablePath:
      process.env.CHROME_PATH ||
      "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe",
    ignoreDefaultArgs: ["--enable-automation"],
    args: [
      "--disable-blink-features=AutomationControlled",
      "--no-first-run",
      "--no-default-browser-check",
    ],
  });

  const pool = new PagePool(browser, workerCount);
  await pool.initialize();

  const results: CheckResult[] = [];
  let nextIndex = 0;
  let completed = 0;

  async function workerLoop(workerId: number): Promise<void> {
    while (true) {
      const index = nextIndex;
      nextIndex += 1;
      if (index >= tasks.length) return;

      const task = tasks[index];
      const page = await pool.acquire();
      try {
        const result = await checkHosted(task, page);
        results.push(result);
        await appendLiveLog(
          [
            new Date().toISOString(),
            String(workerId),
            result.datasetVol,
            result.filename,
            String(result.hosted),
            String(result.status ?? "null"),
            result.note.replace(/\s+/g, " "),
            result.finalUrl,
          ].join("\t"),
        );
        logWriteChain = logWriteChain.then(() =>
          fs.appendFile(
            resumeFilePath,
            `${serializeCheckpointResult(result)}\n`,
            "utf8",
          ),
        );
        await logWriteChain;
      } finally {
        pool.release(page);
      }

      await sleep(randomInt(450, 950));

      completed += 1;
      if (completed % 100 === 0 || completed === tasks.length) {
        console.log(
          `Progress: ${completed}/${tasks.length} (worker ${workerId})`,
        );
      }
    }
  }

  try {
    await Promise.all(
      Array.from({ length: workerCount }, (_, i) => workerLoop(i + 1)),
    );
  } finally {
    await pool.cleanup();
    await browser.close();
  }

  await appendLiveLog(`# completed_at=${new Date().toISOString()}`);
  await logWriteChain;

  await writeOutputs(outDir, [...resumedResults, ...results]);
  console.log(`Done. Output written to ${outDir}`);
}

main().catch((error) => {
  console.error("Fatal error:", error);
  process.exit(1);
});
