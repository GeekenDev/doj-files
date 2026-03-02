import puppeteer from "puppeteer";
import type { Browser, Page } from "puppeteer";
import { firefox as playwrightFirefox } from "playwright";
import * as fs from "fs/promises";
import { createReadStream } from "fs";
import { spawn } from "child_process";
import * as os from "os";
import * as path from "path";
import * as readline from "readline";
import { Pool } from "pg";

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
  sha256: string | null;
  checkedAt: string;
}

interface FetchProbeResult {
  status: number | null;
  contentType: string;
  finalUrl: string;
  accessDenied: boolean;
  sha256: string | null;
  error: string | null;
}

interface PostgresSyncConfig {
  enabled: boolean;
  connectionString: string;
  batchSize: number;
}

interface PostgresUpdateRow {
  timestamp: string;
  deleted: boolean;
  sha256: string | null;
  eftaId: string;
  datasetVol: string;
  fileId: string;
}

interface PostgresQueryExecutor {
  query: (text: string, values?: unknown[]) => Promise<unknown>;
  end?: () => Promise<void>;
}

interface PostgresBatchUpdateAuditRow {
  eftaId: string;
  datasetVol: string;
  fileId: string;
  checkedAt: string | null;
  previousDeleted: boolean | null;
  nextDeleted: boolean | null;
  previousCurrentHash: string | null;
  nextCurrentHash: string | null;
  previousAltered: boolean | null;
  nextAltered: boolean | null;
}

interface PostgresChangeLogEntry {
  datasetNum: number | null;
  datasetVol: string;
  fileId: string;
  eftaId: string;
  checkedAt: string | null;
  previousDeleted: boolean | null;
  nextDeleted: boolean | null;
  previousCurrentHash: string | null;
  nextCurrentHash: string | null;
  previousAltered: boolean | null;
  nextAltered: boolean | null;
  changes: Array<{ field: string; from: string; to: string }>;
}

interface CamoufoxProxyConfig {
  server: string;
  username?: string;
  password?: string;
}

interface CamoufoxServerOptions {
  pythonBin: string;
  startTimeoutMs: number;
  headless: boolean;
  geoip: boolean;
  humanize: boolean;
  showcursor: boolean;
  blockImages: boolean;
  mainWorldEval: boolean;
  debug: boolean;
  proxy?: CamoufoxProxyConfig;
}

const USER_AGENTS = [
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.0.0 Safari/537.36",
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36",
  "Mozilla/5.0 (Macintosh; Intel Mac OS X 13_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.0.0 Safari/537.36",
];
const DEFAULT_POSTGRES_BATCH_SIZE = 2000;
const DEFAULT_POSTGRES_POOL_SIZE = 10;
const DEFAULT_POSTGRES_CONNECTION_STRING = "";
const WARMUP_NAV_PRE_DELAY_MIN_MS = 900;
const WARMUP_NAV_PRE_DELAY_MAX_MS = 2200;
const WARMUP_NAV_POST_DELAY_MIN_MS = 700;
const WARMUP_NAV_POST_DELAY_MAX_MS = 1700;
const CAMOUFOX_SERVER_START_TIMEOUT_MS = 30000;
const DOJ_REFERER_URL = "http://doj365.sharepoint.us/";
const HUMAN_INTERACTION_CHANCE = 0.7;
const HUMAN_MOUSE_MIN_STEPS = 2;
const HUMAN_MOUSE_MAX_STEPS = 6;
const CAMOUFOX_SERVER_PYTHON_SCRIPT = `import sys
import json
import argparse
from camoufox.server import launch_server
if sys.platform == 'win32':
    import codecs
    sys.stdout = codecs.getwriter('utf-8')(sys.stdout.buffer)
    sys.stderr = codecs.getwriter('utf-8')(sys.stderr.buffer)
parser = argparse.ArgumentParser()
parser.add_argument('--config', type=str)
args = parser.parse_args()
config = {}
if args.config:
    config_str = args.config.strip().strip('"\\'')
    config = json.loads(config_str)
launch_server(
    headless=config.get('headless', True),
    geoip=config.get('geoip', True),
    proxy=config.get('proxy'),
    humanize=config.get('humanize', True),
    showcursor=config.get('showcursor', True),
    block_images=config.get('blockImages', False),
    main_world_eval=config.get('mainWorldEval', True),
    debug=config.get('debug', False),
)
`;

function stripAnsi(str: string): string {
  return str.replace(
    /[\u001b\u009b][[()#;?]*(?:[0-9]{1,4}(?:;[0-9]{0,4})*)?[0-9A-ORZcf-nqry=><]/g,
    "",
  );
}

class CamoufoxServerProcess {
  private child: ReturnType<typeof spawn> | null = null;
  private wsEndpoint: string | null = null;
  private readonly options: CamoufoxServerOptions;

  constructor(options: CamoufoxServerOptions) {
    this.options = options;
  }

  async start(): Promise<string> {
    if (this.child) {
      if (this.wsEndpoint) return this.wsEndpoint;
      throw new Error("Camoufox server is already starting/running");
    }

    const tempScriptPath = path.join(
      os.tmpdir(),
      `testing-2-camoufox-server-${process.pid}-${Date.now()}.py`,
    );
    await fs.writeFile(tempScriptPath, CAMOUFOX_SERVER_PYTHON_SCRIPT, "utf8");

    return new Promise((resolve, reject) => {
      const config = {
        headless: this.options.headless,
        geoip: this.options.geoip,
        proxy: this.options.proxy ?? null,
        humanize: this.options.humanize,
        showcursor: this.options.showcursor,
        blockImages: this.options.blockImages,
        mainWorldEval: this.options.mainWorldEval,
        debug: this.options.debug,
      };
      const configArg = JSON.stringify(config).replace(/"/g, '\\"');
      let settled = false;

      const finalizeReject = (error: Error): void => {
        if (settled) return;
        settled = true;
        void fs.unlink(tempScriptPath).catch(() => undefined);
        this.cleanup();
        reject(error);
      };

      const timeoutId = setTimeout(() => {
        finalizeReject(
          new Error(
            `Camoufox server start timeout after ${this.options.startTimeoutMs}ms`,
          ),
        );
      }, this.options.startTimeoutMs);

      try {
        this.child = spawn(
          this.options.pythonBin,
          [
            "-X",
            "utf8",
            tempScriptPath,
            "--config",
            `"${configArg}"`,
          ],
          {
            env: process.env,
            shell: process.platform === "win32",
            stdio: ["pipe", "pipe", "pipe"],
          },
        );
      } catch (error) {
        clearTimeout(timeoutId);
        finalizeReject(
          new Error(
            `Failed to spawn Camoufox python process: ${
              error instanceof Error ? error.message : String(error)
            }`,
          ),
        );
        return;
      }

      this.child.stdout?.on("data", (data) => {
        const text = stripAnsi(String(data ?? ""));
        const match = text.match(/ws:\/\/[^:\s]*:[0-9]+\/[a-zA-Z0-9]+/);
        if (!match) return;
        this.wsEndpoint = match[0];
        if (settled) return;
        settled = true;
        clearTimeout(timeoutId);
        void fs.unlink(tempScriptPath).catch(() => undefined);
        resolve(this.wsEndpoint);
      });

      this.child.stderr?.on("data", (data) => {
        const text = String(data ?? "").trim();
        if (text.length > 0) {
          console.warn(`[camoufox-server] ${text}`);
        }
      });

      this.child.on("error", (error) => {
        clearTimeout(timeoutId);
        finalizeReject(
          new Error(`Camoufox server process error: ${error.message}`),
        );
      });

      this.child.on("exit", (code, signal) => {
        clearTimeout(timeoutId);
        if (settled && this.wsEndpoint) {
          this.cleanup();
          return;
        }
        finalizeReject(
          new Error(
            `Camoufox server exited before ready (code=${String(code)}, signal=${String(signal)})`,
          ),
        );
      });
    });
  }

  async stop(): Promise<void> {
    if (!this.child) return;
    const pid = this.child.pid;
    if (!pid) {
      this.cleanup();
      return;
    }

    if (process.platform === "win32") {
      await new Promise<void>((resolve) => {
        const killer = spawn("taskkill", ["/pid", String(pid), "/T", "/F"], {
          stdio: "ignore",
        });
        killer.on("exit", () => resolve());
        killer.on("error", () => resolve());
      });
    } else {
      this.child.kill("SIGKILL");
      await new Promise<void>((resolve) => {
        this.child?.once("exit", () => resolve());
      });
    }

    this.cleanup();
  }

  private cleanup(): void {
    this.child = null;
    this.wsEndpoint = null;
  }
}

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
    result.sha256 || "",
    result.checkedAt || "",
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
  const finalUrl = parts[5] ?? "";
  const sha256Raw = parts.length >= 7 ? parts[6] : "";
  const checkedAtRaw = parts.length >= 8 ? parts[7] : "";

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
    sha256: sha256Raw || null,
    checkedAt: checkedAtRaw || "",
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

async function withTimeout<T>(
  promise: Promise<T>,
  timeoutMs: number,
  label: string,
): Promise<T | undefined> {
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      console.warn(`Warning: timed out after ${timeoutMs}ms: ${label}`);
      resolve(undefined);
    }, timeoutMs);

    promise
      .then((value) => {
        clearTimeout(timer);
        resolve(value);
      })
      .catch((error) => {
        clearTimeout(timer);
        console.warn(
          `Warning: ${label} failed: ${error instanceof Error ? error.message : String(error)}`,
        );
        resolve(undefined);
      });
  });
}

async function configurePageFingerprint(
  page: Page,
  useCamoufox: boolean,
): Promise<void> {
  const userAgent = USER_AGENTS[randomInt(0, USER_AGENTS.length - 1)];
  if (!useCamoufox) {
    await withTimeout(page.setUserAgent(userAgent), 5000, "page.setUserAgent");
    await withTimeout(
      page.setViewport({
        width: randomInt(1366, 1920),
        height: randomInt(768, 1080),
        deviceScaleFactor: 1,
      }),
      5000,
      "page.setViewport",
    );
    await withTimeout(
      page.setExtraHTTPHeaders({
        "accept-language": "en-US,en;q=0.9",
      }),
      5000,
      "page.setExtraHTTPHeaders",
    );
  }

  // Best-effort only: do not fail the run if CDP is momentarily saturated.
  if (!useCamoufox) {
    await withTimeout(
      page.evaluateOnNewDocument(() => {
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
      }),
      5000,
      "page.evaluateOnNewDocument",
    );
  }
}

class PagePool {
  private pages: Page[] = [];
  private available: Page[] = [];
  private inUse = new Set<Page>();
  private waiting: ((page: Page) => void)[] = [];
  private createdCount = 0;
  private readonly browser: Browser;
  private readonly poolSize: number;
  private readonly useCamoufox: boolean;

  constructor(browser: Browser, poolSize: number, useCamoufox: boolean) {
    this.browser = browser;
    this.poolSize = poolSize;
    this.useCamoufox = useCamoufox;
  }

  private async createConfiguredPage(): Promise<Page> {
    console.log(
      `Initializing worker tab ${this.createdCount + 1}/${this.poolSize}...`,
    );
    const page = await this.browser.newPage();
    page.setDefaultTimeout(30000);
    await configurePageFingerprint(page, this.useCamoufox);
    this.pages.push(page);
    this.createdCount += 1;
    return page;
  }

  async initialize(): Promise<void> {
    // Lazy allocation: pages are created on demand in acquire().
  }

  async acquire(): Promise<Page> {
    if (this.available.length > 0) {
      const page = this.available.pop()!;
      this.inUse.add(page);
      return page;
    }

    if (this.createdCount < this.poolSize) {
      const page = await this.createConfiguredPage();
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
    const textPattern = /i\s*(am|'?m)\s*not\s*a\s*robot/i;
    const candidates = Array.from(
      document.querySelectorAll("button, a, input[type='button'], input[type='submit']"),
    );

    for (const el of candidates) {
      const inputEl = el as HTMLInputElement;
      const label = [
        inputEl.value || "",
        el.textContent || "",
        el.getAttribute("aria-label") || "",
        el.getAttribute("title") || "",
      ]
        .join(" ")
        .trim();

      if (textPattern.test(label)) {
        (el as HTMLElement).click();
        return true;
      }
    }
    return false;
  });
}

async function simulateHumanInteraction(page: Page): Promise<void> {
  if (Math.random() > HUMAN_INTERACTION_CHANCE) return;

  const viewport = await page
    .evaluate(() => ({
      width: Math.max(400, Math.floor(window.innerWidth || 1366)),
      height: Math.max(300, Math.floor(window.innerHeight || 768)),
    }))
    .catch(() => null);
  if (!viewport) return;

  let currentX = randomInt(40, Math.max(41, viewport.width - 40));
  let currentY = randomInt(40, Math.max(41, viewport.height - 40));
  const moveCount = randomInt(HUMAN_MOUSE_MIN_STEPS, HUMAN_MOUSE_MAX_STEPS);

  for (let i = 0; i < moveCount; i++) {
    currentX = Math.max(
      20,
      Math.min(viewport.width - 20, currentX + randomInt(-220, 220)),
    );
    currentY = Math.max(
      20,
      Math.min(viewport.height - 20, currentY + randomInt(-160, 160)),
    );
    await page
      .evaluate(
        ({ x, y }) => {
          const evt = new MouseEvent("mousemove", {
            bubbles: true,
            cancelable: true,
            clientX: x,
            clientY: y,
          });
          document.dispatchEvent(evt);
        },
        { x: currentX, y: currentY },
      )
      .catch(() => undefined);
    await sleep(randomInt(40, 180));
  }

  if (Math.random() < 0.8) {
    await page
      .evaluate(
        ({ dx, dy }) => {
          window.scrollBy(dx, dy);
        },
        {
          dx: randomInt(-30, 30),
          dy: randomInt(-500, 900),
        },
      )
      .catch(() => undefined);
    await sleep(randomInt(50, 220));
  }
}

function isSharepointAccessDeniedUrl(urlValue: string): boolean {
  const url = (urlValue || "").toLowerCase();
  return (
    url.includes("doj365.sharepoint.us") &&
    url.includes("/_layouts/15/accessdenied.aspx")
  );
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

async function clickGoToDojDisclosuresButton(page: Page): Promise<boolean> {
  return page.evaluate(() => {
    const textPattern = /go\s+to\s+doj\s+disclosures/i;
    const candidates = Array.from(
      document.querySelectorAll("a, button, input[type='button'], input[type='submit']"),
    );

    for (const el of candidates) {
      const inputEl = el as HTMLInputElement;
      const label =
        (inputEl.value || "") +
        " " +
        (el.textContent || "") +
        " " +
        (el.getAttribute("aria-label") || "");
      if (textPattern.test(label)) {
        (el as HTMLElement).click();
        return true;
      }
    }
    return false;
  });
}

async function runEpsteinStartupProcedure(
  page: Page,
  workerId: number,
): Promise<boolean> {
  try {
    await page.goto("https://www.justice.gov/epstein", {
      waitUntil: "domcontentloaded",
      timeout: 30000,
    });

    await sleep(randomInt(1000, 3000));
    const clickedRobotOnEntry = await clickNotRobotButton(page).catch(
      () => false,
    );
    if (clickedRobotOnEntry) {
      await sleep(3000);
    }

    const clickedAgeYes = await clickAgeYesButton(page).catch(() => false);
    if (!clickedAgeYes) {
      return false;
    }
    await sleep(randomInt(250, 700));

    const clickedGoToDisclosures = await clickGoToDojDisclosuresButton(
      page,
    ).catch(() => false);
    if (!clickedGoToDisclosures) {
      return false;
    }
    await sleep(randomInt(400, 1000));
    const clickedRobotAfterDisclosures = await clickNotRobotButton(page).catch(
      () => false,
    );
    if (clickedRobotAfterDisclosures) {
      await sleep(3000);
    }

    return true;
  } catch (error) {
    console.warn(
      `Worker ${workerId} startup entry flow failed: ${
        error instanceof Error ? error.message : String(error)
      }`,
    );
    return false;
  }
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

function buildDatasetListingUrl(datasetNum: number, pageNum = 1): string {
  const base = `https://www.justice.gov/epstein/doj-disclosures/data-set-${datasetNum}-files`;
  return `${base}?page=${Math.max(1, pageNum)}`;
}

async function warmupDatasetSession(
  page: Page,
  datasetNum: number,
  pageNum: number,
): Promise<boolean> {
  const datasetUrl = buildDatasetListingUrl(datasetNum, pageNum);
  try {
    await sleep(
      randomInt(WARMUP_NAV_PRE_DELAY_MIN_MS, WARMUP_NAV_PRE_DELAY_MAX_MS),
    );
    await page.goto(datasetUrl, {
      waitUntil: "domcontentloaded",
      timeout: 30000,
    });
    const clickedAge = await clickAgeYesButton(page).catch(() => false);
    if (clickedAge) {
      await sleep(200);
    }
    const clickedRobotPreWait = await clickNotRobotButton(page).catch(
      () => false,
    );
    if (clickedRobotPreWait) {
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
    const clickedRobotPostWait = await clickNotRobotButton(page).catch(
      () => false,
    );
    if (clickedRobotPostWait) {
      await sleep(3000);
    }
    await sleep(
      randomInt(WARMUP_NAV_POST_DELAY_MIN_MS, WARMUP_NAV_POST_DELAY_MAX_MS),
    );
    return true;
  } catch {
    // Best effort only: caller can continue probing and retry warm-up on demand.
    await sleep(
      randomInt(WARMUP_NAV_POST_DELAY_MIN_MS, WARMUP_NAV_POST_DELAY_MAX_MS),
    );
    return false;
  }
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

function shouldApplySlowDelay(result: CheckResult): boolean {
  const note = (result.note || "").toLowerCase();
  if (
    result.status === 401 ||
    result.status === 403 ||
    result.status === 429 ||
    result.status === 503
  ) {
    return true;
  }
  return (
    note.includes("akamai-blocked") ||
    note.includes("sharepoint-access-denied") ||
    note.includes("clicked-not-a-robot") ||
    note.includes("clicked-age-yes") ||
    note.includes("rate-limited") ||
    note.includes("forbidden") ||
    note.includes("service-unavailable")
  );
}

function isSessionGateRedirect(result: CheckResult): boolean {
  const url = (result.finalUrl || "").toLowerCase();
  if (result.status === 401) return true;
  return (
    url.includes("/epstein/doj-disclosures") ||
    isSharepointAccessDeniedUrl(url)
  );
}

function eftaIdFromFilename(filenameValue: string): string {
  return path.parse(String(filenameValue).trim()).name.trim().toUpperCase();
}

function toPostgresUpdateRow(result: CheckResult): PostgresUpdateRow | null {
  // Skip unknown results so blocks/transient failures do not overwrite state.
  if (result.hosted === null) return null;

  const eftaId = eftaIdFromFilename(result.filename);
  if (!eftaId) return null;

  return {
    timestamp: result.checkedAt || new Date().toISOString(),
    deleted: !result.hosted,
    sha256: result.sha256 ? result.sha256.toLowerCase() : null,
    eftaId,
    datasetVol: result.datasetVol,
    fileId: eftaId,
  };
}

function isPostgresSyncEligibleResult(result: CheckResult): boolean {
  if (
    result.hosted === true &&
    result.status === 200 &&
    result.note === "ok-pdf"
  ) {
    return true;
  }
  if (
    result.hosted === false &&
    result.status === 404 &&
    result.note === "not-found"
  ) {
    return true;
  }
  return false;
}

function buildPostgresPool(connectionString: string, max: number) {
  const sslRequired = /(?:[?&]sslmode=require(?:&|$))/i.test(connectionString);
  return new Pool({
    connectionString,
    max,
    allowExitOnIdle: true,
    ssl: sslRequired ? { rejectUnauthorized: false } : undefined,
  });
}

async function syncPostgresBatch(
  config: PostgresSyncConfig,
  rows: PostgresUpdateRow[],
  postgresPool: PostgresQueryExecutor,
): Promise<PostgresBatchUpdateAuditRow[]> {
  if (!config.enabled || rows.length === 0) return [];
  const timestamps = rows.map((row) => row.timestamp);
  const deletedFlags = rows.map((row) => row.deleted);
  const sha256Values = rows.map((row) => row.sha256);
  const eftaIds = rows.map((row) => row.eftaId);
  const datasetVols = rows.map((row) => row.datasetVol);
  const fileIds = rows.map((row) => row.fileId);

  const queryResult = (await postgresPool.query(
    `WITH incoming AS (
  SELECT *
  FROM UNNEST(
    $1::text[],
    $2::boolean[],
    $3::text[],
    $4::text[],
    $5::text[],
    $6::text[]
  ) AS u(last_checked, deleted, current_hash, efta_id, dataset_vol, file_id)
),
matched AS (
  SELECT
    f.efta_id,
    i.dataset_vol,
    i.file_id,
    f.deleted AS previous_deleted,
    f.current_hash AS previous_current_hash,
    f.altered AS previous_altered,
    i.last_checked,
    i.deleted,
    i.current_hash
  FROM public.files AS f
  INNER JOIN incoming AS i
    ON f.efta_id = i.efta_id
),
updated AS (
  UPDATE public.files AS f
SET last_checked = u.last_checked::timestamptz,
    deleted = u.deleted::boolean,
    current_hash = u.current_hash::text,
    altered = CASE
      WHEN f.original_hash IS NOT NULL
        AND u.current_hash IS NOT NULL
        AND LOWER(f.original_hash) = LOWER(u.current_hash)
      THEN FALSE
      WHEN f.original_hash IS NOT NULL
        AND u.current_hash IS NOT NULL
        AND LOWER(f.original_hash) <> LOWER(u.current_hash)
      THEN TRUE
      ELSE f.altered
    END
  FROM matched AS u
  WHERE f.efta_id = u.efta_id
  RETURNING
    f.efta_id,
    u.dataset_vol,
    u.file_id,
    f.last_checked AS checked_at,
    u.previous_deleted,
    f.deleted AS next_deleted,
    u.previous_current_hash,
    f.current_hash AS next_current_hash,
    u.previous_altered,
    f.altered AS next_altered
)
SELECT
  efta_id,
  dataset_vol,
  file_id,
  checked_at,
  previous_deleted,
  next_deleted,
  previous_current_hash,
  next_current_hash,
  previous_altered,
  next_altered
FROM updated;`,
    [timestamps, deletedFlags, sha256Values, eftaIds, datasetVols, fileIds],
  )) as { rows?: unknown[] };

  const rawRows = Array.isArray(queryResult.rows) ? queryResult.rows : [];
  return rawRows
    .map((row) => row as Record<string, unknown>)
    .filter((row) => typeof row.efta_id === "string")
    .map((row) => ({
      eftaId: row.efta_id as string,
      datasetVol:
        typeof row.dataset_vol === "string" ? row.dataset_vol : "unknown",
      fileId: typeof row.file_id === "string" ? row.file_id : "",
      checkedAt: typeof row.checked_at === "string" ? row.checked_at : null,
      previousDeleted:
        row.previous_deleted == null ? null : Boolean(row.previous_deleted),
      nextDeleted: row.next_deleted == null ? null : Boolean(row.next_deleted),
      previousCurrentHash:
        typeof row.previous_current_hash === "string"
          ? row.previous_current_hash
          : null,
      nextCurrentHash:
        typeof row.next_current_hash === "string" ? row.next_current_hash : null,
      previousAltered:
        row.previous_altered == null ? null : Boolean(row.previous_altered),
      nextAltered: row.next_altered == null ? null : Boolean(row.next_altered),
    }));
}

function formatAuditValue(value: boolean | string | null): string {
  if (value === null) return "null";
  if (typeof value === "boolean") return value ? "true" : "false";
  return value;
}

function datasetVolToNum(datasetVol: string): number | null {
  const match = String(datasetVol || "")
    .trim()
    .match(/^VOL0*(\d+)$/i);
  if (!match) return null;
  const datasetNum = Number.parseInt(match[1], 10);
  return Number.isInteger(datasetNum) && datasetNum > 0 ? datasetNum : null;
}

function toPostgresUpdateChangeParts(
  auditRow: PostgresBatchUpdateAuditRow,
): string[] {
  const changes: string[] = [];
  if (auditRow.previousDeleted !== auditRow.nextDeleted) {
    changes.push(
      `deleted:${formatAuditValue(auditRow.previousDeleted)}->${formatAuditValue(auditRow.nextDeleted)}`,
    );
  }
  if (auditRow.previousCurrentHash !== auditRow.nextCurrentHash) {
    changes.push(
      `current_hash:${formatAuditValue(auditRow.previousCurrentHash)}->${formatAuditValue(auditRow.nextCurrentHash)}`,
    );
  }
  if (auditRow.previousAltered !== auditRow.nextAltered) {
    changes.push(
      `altered:${formatAuditValue(auditRow.previousAltered)}->${formatAuditValue(auditRow.nextAltered)}`,
    );
  }
  return changes;
}

function logPostgresBatchAuditRows(rows: PostgresBatchUpdateAuditRow[]): void {
  for (const row of rows) {
    const changes = toPostgresUpdateChangeParts(row);
    if (changes.length === 0) {
      console.log(`Postgres update row: efta_id=${row.eftaId} no field changes`);
      continue;
    }
    console.log(
      `Postgres update row: efta_id=${row.eftaId} ${changes.join(" ")}`,
    );
  }
}

function toPostgresChangeLogEntries(
  rows: PostgresBatchUpdateAuditRow[],
): PostgresChangeLogEntry[] {
  const entries: PostgresChangeLogEntry[] = [];
  for (const row of rows) {
    const changes: Array<{ field: string; from: string; to: string }> = [
      row.previousDeleted !== row.nextDeleted
        ? {
            field: "deleted",
            from: formatAuditValue(row.previousDeleted),
            to: formatAuditValue(row.nextDeleted),
          }
        : null,
      row.previousCurrentHash !== row.nextCurrentHash
        ? {
            field: "current_hash",
            from: formatAuditValue(row.previousCurrentHash),
            to: formatAuditValue(row.nextCurrentHash),
          }
        : null,
      row.previousAltered !== row.nextAltered
        ? {
            field: "altered",
            from: formatAuditValue(row.previousAltered),
            to: formatAuditValue(row.nextAltered),
          }
        : null,
    ].filter((change): change is { field: string; from: string; to: string } =>
      Boolean(change),
    );
    if (changes.length === 0) continue;
    entries.push({
      datasetNum: datasetVolToNum(row.datasetVol),
      datasetVol: row.datasetVol || "unknown",
      fileId: row.fileId || row.eftaId,
      eftaId: row.eftaId,
      checkedAt: row.checkedAt,
      previousDeleted: row.previousDeleted,
      nextDeleted: row.nextDeleted,
      previousCurrentHash: row.previousCurrentHash,
      nextCurrentHash: row.nextCurrentHash,
      previousAltered: row.previousAltered,
      nextAltered: row.nextAltered,
      changes,
    });
  }
  return entries;
}

function toPostgresChangeLogLines(
  entries: PostgresChangeLogEntry[],
): string[] {
  return entries.map((entry) =>
    JSON.stringify({
      dataset: entry.datasetVol,
      fileID: entry.fileId,
      eftaId: entry.eftaId,
      checkedAt: entry.checkedAt,
      changes: entry.changes,
    }),
  );
}

async function ensurePostgresChangeLogTable(
  postgresPool: PostgresQueryExecutor,
): Promise<void> {
  await postgresPool.query(
    `CREATE TABLE IF NOT EXISTS public.files_change_log (
  id BIGSERIAL PRIMARY KEY,
  run_started_at timestamptz NOT NULL,
  checked_at timestamptz NULL,
  logged_at timestamptz NOT NULL DEFAULT NOW(),
  dataset_num integer NULL,
  dataset_vol text NOT NULL,
  file_id text NOT NULL,
  efta_id text NOT NULL,
  deleted_before boolean NULL,
  deleted_after boolean NULL,
  current_hash_before text NULL,
  current_hash_after text NULL,
  altered_before boolean NULL,
  altered_after boolean NULL,
  changes jsonb NOT NULL
);`,
  );
  await postgresPool.query(
    `CREATE INDEX IF NOT EXISTS idx_files_change_log_run_started_at
ON public.files_change_log (run_started_at);`,
  );
  await postgresPool.query(
    `CREATE INDEX IF NOT EXISTS idx_files_change_log_dataset_file
ON public.files_change_log (dataset_num, file_id);`,
  );
}

async function insertPostgresChangeLogEntries(
  postgresPool: PostgresQueryExecutor,
  runStartedAtIso: string,
  entries: PostgresChangeLogEntry[],
): Promise<void> {
  if (entries.length === 0) return;

  const runStartedAtValues = entries.map(() => runStartedAtIso);
  const checkedAtValues = entries.map((entry) => entry.checkedAt);
  const datasetNumValues = entries.map((entry) => entry.datasetNum);
  const datasetVolValues = entries.map((entry) => entry.datasetVol);
  const fileIdValues = entries.map((entry) => entry.fileId);
  const eftaIdValues = entries.map((entry) => entry.eftaId);
  const deletedBeforeValues = entries.map((entry) => entry.previousDeleted);
  const deletedAfterValues = entries.map((entry) => entry.nextDeleted);
  const currentHashBeforeValues = entries.map(
    (entry) => entry.previousCurrentHash,
  );
  const currentHashAfterValues = entries.map((entry) => entry.nextCurrentHash);
  const alteredBeforeValues = entries.map((entry) => entry.previousAltered);
  const alteredAfterValues = entries.map((entry) => entry.nextAltered);
  const changesValues = entries.map((entry) => JSON.stringify(entry.changes));

  await postgresPool.query(
    `INSERT INTO public.files_change_log (
  run_started_at,
  checked_at,
  dataset_num,
  dataset_vol,
  file_id,
  efta_id,
  deleted_before,
  deleted_after,
  current_hash_before,
  current_hash_after,
  altered_before,
  altered_after,
  changes
)
SELECT
  u.run_started_at::timestamptz,
  u.checked_at::timestamptz,
  u.dataset_num::integer,
  u.dataset_vol::text,
  u.file_id::text,
  u.efta_id::text,
  u.deleted_before::boolean,
  u.deleted_after::boolean,
  u.current_hash_before::text,
  u.current_hash_after::text,
  u.altered_before::boolean,
  u.altered_after::boolean,
  u.changes::jsonb
FROM UNNEST(
  $1::text[],
  $2::text[],
  $3::integer[],
  $4::text[],
  $5::text[],
  $6::text[],
  $7::boolean[],
  $8::boolean[],
  $9::text[],
  $10::text[],
  $11::boolean[],
  $12::boolean[],
  $13::text[]
) AS u(
  run_started_at,
  checked_at,
  dataset_num,
  dataset_vol,
  file_id,
  efta_id,
  deleted_before,
  deleted_after,
  current_hash_before,
  current_hash_after,
  altered_before,
  altered_after,
  changes
);`,
    [
      runStartedAtValues,
      checkedAtValues,
      datasetNumValues,
      datasetVolValues,
      fileIdValues,
      eftaIdValues,
      deletedBeforeValues,
      deletedAfterValues,
      currentHashBeforeValues,
      currentHashAfterValues,
      alteredBeforeValues,
      alteredAfterValues,
      changesValues,
    ],
  );
}

function buildPostgresRowsFromResumeResults(
  results: CheckResult[],
): PostgresUpdateRow[] {
  const rows: PostgresUpdateRow[] = [];
  for (const result of results) {
    if (!isPostgresSyncEligibleResult(result)) continue;
    const row = toPostgresUpdateRow(result);
    if (row) {
      rows.push(row);
    }
  }
  return rows;
}

async function probeFileViaFetch(
  page: Page,
  url: string,
  includeSha256: boolean,
): Promise<FetchProbeResult> {
  return page.evaluate(
    async ({ targetUrl, shouldHash, refererUrl }) => {
      const result: FetchProbeResult = {
        status: null,
        contentType: "",
        finalUrl: targetUrl,
        accessDenied: false,
        sha256: null,
        error: null,
      };

      try {
        const getResp = await fetch(targetUrl, {
          method: "GET",
          credentials: "include",
          redirect: "follow",
          cache: "no-store",
          referrer: refererUrl,
          referrerPolicy: "no-referrer-when-downgrade",
        });
        result.status = getResp.status;
        result.contentType = (
          getResp.headers.get("content-type") || ""
        ).toLowerCase();
        result.finalUrl = getResp.url || targetUrl;

        if (result.status === 200 && !result.contentType.includes("text/html")) {
          const body = await getResp.arrayBuffer();
          if (shouldHash) {
            const hashBuffer = await crypto.subtle.digest("SHA-256", body);
            const hashView = new DataView(hashBuffer);
            let hashHex = "";
            for (let i = 0; i < hashView.byteLength; i++) {
              hashHex += hashView.getUint8(i).toString(16).padStart(2, "0");
            }
            result.sha256 = hashHex;
          }
        } else {
          const text = (await getResp.text()).toLowerCase();
          result.accessDenied = text.includes("access denied");
        }
      } catch (error) {
        result.error = error instanceof Error ? error.message : String(error);
      }

      return result;
    },
    { targetUrl: url, shouldHash: includeSha256, refererUrl: DOJ_REFERER_URL },
  );
}

async function checkHosted(
  task: MissingTask,
  page: Page,
  includeSha256: boolean,
): Promise<CheckResult> {
  const maxAttempts = 3;
  let lastStatus: number | null = null;
  let lastNote = "unknown";

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      const clickedPreProbe = await clickNotRobotButton(page).catch(() => false);
      if (clickedPreProbe) {
        lastNote = "clicked-not-a-robot";
        await sleep(500);
      }
      const clickedAge = await clickAgeYesButton(page).catch(() => false);
      if (clickedAge) {
        lastNote = "clicked-age-yes";
        await sleep(500);
      }

      const probe = await probeFileViaFetch(page, task.url, includeSha256);
      if (probe.error) {
        lastNote = `fetch-error:${probe.error}`;
      }
      if (isSharepointAccessDeniedUrl(probe.finalUrl)) {
        lastStatus = probe.status;
        return {
          ...task,
          hosted: null,
          status: probe.status,
          note: "sharepoint-access-denied",
          finalUrl: probe.finalUrl,
          sha256: null,
          checkedAt: new Date().toISOString(),
        };
      }
      let status = probe.status;
      lastStatus = status;

      const clicked = await clickNotRobotButton(page).catch(() => false);
      if (clicked) {
        lastNote = "clicked-not-a-robot";
        await sleep(500);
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
            sha256: null,
            checkedAt: new Date().toISOString(),
          };
        }
        return {
          ...task,
          hosted: false,
          status,
          note: "not-found",
          finalUrl: probe.finalUrl || page.url(),
          sha256: null,
          checkedAt: new Date().toISOString(),
        };
      }

      if (status === 200) {
        const classified = classify200FromContentType(probe.contentType);
        if (includeSha256 && classified.hosted === true && !probe.sha256) {
          lastNote = probe.error
            ? `sha256-error:${probe.error}`
            : "sha256-missing";
          await sleep(500 * attempt);
          continue;
        }
        return {
          ...task,
          hosted: classified.hosted,
          status,
          note: classified.note,
          finalUrl: probe.finalUrl || page.url(),
          sha256: classified.hosted === true ? probe.sha256 : null,
          checkedAt: new Date().toISOString(),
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

    await sleep(200 * attempt);
  }

  return {
    ...task,
    hosted: null,
    status: lastStatus,
    note: lastNote,
    finalUrl: page.url(),
    sha256: null,
    checkedAt: new Date().toISOString(),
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

async function buildTasksFromDbListFile(
  listPath: string,
): Promise<MissingTask[]> {
  const raw = await fs.readFile(listPath, "utf8");
  const lines = raw
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line.length > 0);

  const tasks: MissingTask[] = [];
  const seen = new Set<string>();

  for (const line of lines) {
    if (
      /^datasetVol\s+datasetNum\s+filename$/i.test(line.replace(/\t+/g, " "))
    ) {
      continue;
    }
    const parts = line.split("\t");
    if (parts.length < 3) continue;

    const datasetNum = Number.parseInt(parts[1], 10);
    const filename = parts[2]?.trim();
    if (!Number.isInteger(datasetNum) || datasetNum < 1 || !filename) {
      continue;
    }
    const datasetVol = `VOL${String(datasetNum).padStart(5, "0")}`;
    const key = taskKey(datasetNum, filename);
    if (seen.has(key)) continue;
    seen.add(key);

    tasks.push({
      datasetVol,
      datasetNum,
      filename,
      url: `https://www.justice.gov/epstein/files/DataSet%20${datasetNum}/${encodeURIComponent(filename)}`,
    });
  }

  return tasks;
}

async function buildTasksFromAllFilesFile(
  listPath: string,
): Promise<MissingTask[]> {
  const raw = await fs.readFile(listPath, "utf8");
  const lines = raw
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line.length > 0);

  const tasks: MissingTask[] = [];
  const seen = new Set<string>();

  for (const line of lines) {
    if (/^dataset\s+filename$/i.test(line.replace(/\t+/g, " "))) {
      continue;
    }
    const parts = line.split("\t");
    if (parts.length < 2) continue;

    const datasetNum = Number.parseInt(parts[0], 10);
    const filename = parts[1]?.trim();
    if (!Number.isInteger(datasetNum) || datasetNum < 1 || !filename) {
      continue;
    }

    const datasetVol = `VOL${String(datasetNum).padStart(5, "0")}`;
    const key = taskKey(datasetNum, filename);
    if (seen.has(key)) continue;
    seen.add(key);

    tasks.push({
      datasetVol,
      datasetNum,
      filename,
      url: `https://www.justice.gov/epstein/files/DataSet%20${datasetNum}/${encodeURIComponent(filename)}`,
    });
  }

  return tasks;
}

async function buildTasksFromPostgresDeleted(
  postgresPool: PostgresQueryExecutor,
  datasetNum: number,
): Promise<MissingTask[]> {
  const queryResult = (await postgresPool.query(
    `SELECT efta_id
FROM public.files
WHERE dataset = $1
  AND deleted = TRUE AND parent_efta_id is null
ORDER BY efta_id ASC;`,
    [datasetNum],
  )) as { rows?: unknown[] };

  const datasetVol = datasetNumToVol(datasetNum);
  const rows = Array.isArray(queryResult.rows) ? queryResult.rows : [];
  const tasks: MissingTask[] = [];
  const seen = new Set<string>();

  for (const rawRow of rows) {
    const row = rawRow as Record<string, unknown>;
    const eftaId =
      typeof row.efta_id === "string" ? row.efta_id.trim().toUpperCase() : "";
    if (!eftaId) continue;
    const filename = eftaId.endsWith(".PDF") ? eftaId : `${eftaId}.pdf`;
    const key = taskKey(datasetNum, filename);
    if (seen.has(key)) continue;
    seen.add(key);
    tasks.push({
      datasetVol,
      datasetNum,
      filename,
      url: `https://www.justice.gov/epstein/files/DataSet%20${datasetNum}/${encodeURIComponent(filename)}`,
    });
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
  includeSha256: boolean,
  workerCount: number,
): Promise<void> {
  await fs.mkdir(outDir, { recursive: true });
  const latestByKey = new Map<string, CheckResult>();
  for (const result of results) {
    latestByKey.set(taskKey(result.datasetNum, result.filename), result);
  }
  const dedupedResults = Array.from(latestByKey.values());
  const byDataset = new Map<string, CheckResult[]>();

  for (const result of dedupedResults) {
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
            `${r.filename}\tstatus=${r.status ?? "null"}\tnote=${r.note}\turl=${r.finalUrl}\tsha256=${r.sha256 ?? ""}`,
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

  const orderedResults = [...dedupedResults].sort((a, b) => {
    const byDataset = a.datasetNum - b.datasetNum;
    if (byDataset !== 0) return byDataset;
    return a.filename.localeCompare(b.filename);
  });
  await fs.writeFile(
    path.join(outDir, "final_results.tsv"),
    [
      "timestamp\tdatasetVol\tdatasetNum\tfilename\thosted\tstatus\tnote\turl\tsha256",
      ...orderedResults.map((r) =>
        [
          r.checkedAt ?? "",
          r.datasetVol,
          String(r.datasetNum),
          r.filename,
          String(r.hosted),
          String(r.status ?? "null"),
          r.note,
          r.finalUrl,
          r.sha256 ?? "",
        ].join("\t"),
      ),
    ].join("\n") + "\n",
    "utf8",
  );

  await fs.writeFile(
    path.join(outDir, "summary.json"),
    JSON.stringify(
      {
        timestamp: new Date().toISOString(),
        workerCount,
        sha256Enabled: includeSha256,
        datasets: summary,
      },
      null,
      2,
    ),
    "utf8",
  );
}

function formatEta(totalMinutes: number): string {
  if (!Number.isFinite(totalMinutes) || totalMinutes < 0) {
    return "unknown";
  }
  const totalMins = Math.max(0, Math.round(totalMinutes));
  const days = Math.floor(totalMins / (60 * 24));
  const hours = Math.floor((totalMins % (60 * 24)) / 60);
  const minutes = totalMins % 60;
  if (days > 0) {
    return `${days}d ${hours}h ${minutes}m`;
  }
  if (hours > 0) {
    return `${hours}h ${minutes}m`;
  }
  return `${minutes}m`;
}

async function loadWsEndpointsFromFile(filePath: string): Promise<string[]> {
  const raw = await fs.readFile(filePath, "utf8");
  const endpoints = raw
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line.length > 0 && !line.startsWith("#"));
  return Array.from(new Set(endpoints));
}

async function readDotEnvVar(
  filePath: string,
  key: string,
): Promise<string | null> {
  let raw: string;
  try {
    raw = await fs.readFile(filePath, "utf8");
  } catch (error) {
    if ((error as NodeJS.ErrnoException)?.code === "ENOENT") {
      return null;
    }
    throw error;
  }

  const lines = raw.replace(/^\uFEFF/, "").split(/\r?\n/);
  for (const line of lines) {
    const trimmed = line.trim();
    if (trimmed.length === 0 || trimmed.startsWith("#")) continue;
    const withoutExport = trimmed.startsWith("export ")
      ? trimmed.slice("export ".length).trim()
      : trimmed;
    const eqIdx = withoutExport.indexOf("=");
    if (eqIdx < 1) continue;

    const parsedKey = withoutExport.slice(0, eqIdx).trim();
    if (parsedKey !== key) continue;

    const rawValue = withoutExport.slice(eqIdx + 1).trim();
    if (
      rawValue.length >= 2 &&
      ((rawValue.startsWith('"') && rawValue.endsWith('"')) ||
        (rawValue.startsWith("'") && rawValue.endsWith("'")))
    ) {
      return rawValue.slice(1, -1);
    }
    return rawValue;
  }

  return null;
}

function printHelp(): void {
  const lines = [
    "Usage:",
    "  node scripts/testing-2.ts [missingDir] [outDir] [options]",
    "",
    "Positional args:",
    "  missingDir                      Directory of VOL*_missing_from_latest_scrape.txt files",
    "                                  Default: scraped_data/missing_files",
    "  outDir                          Output directory",
    "                                  Default: scraped_data/hosting_check",
    "",
    "Flags:",
    "  -h, --help                      Show this help and exit",
    "  --headed                        Accepted (no-op). Browser runs headed by default",
    "  --headless                      Not supported; throws an error",
    "  --dataset <num|VOL00009>        Restrict to one dataset",
    "  --skip-datasets <a,b,c>         Skip one or more datasets",
    "  --workers <n>                   Number of workers",
    "                                  Default: 14 (or 4 when Camoufox/WS is used)",
    "  --parallel-per-worker <n>       Concurrent page slots per worker",
    "                                  Default: 1",
    "  --batch-size <n>                Files checked per dataset page warmup",
    "                                  Default: 25",
    "  --min-delay-ms <n>              Slow-path inter-task delay minimum",
    "                                  Default: 150",
    "  --max-delay-ms <n>              Slow-path inter-task delay maximum",
    "                                  Default: 450",
    "  --fast-min-delay-ms <n>         Fast-path inter-task delay minimum",
    "                                  Default: 25",
    "  --fast-max-delay-ms <n>         Fast-path inter-task delay maximum",
    "                                  Default: 90",
    "  --worker-stagger-ms <n>         Delay between worker startups",
    "                                  Default: adaptive (250 local, 1200-3000 WS/Camoufox)",
    "  --postgres                      Incremental Postgres sync for ok-pdf/not-found results",
    "  --postgres-url <url>            Postgres connection string",
    "  --postgres-batch-size <n>       Postgres updates per batch",
    "                                  Default: 2000",
    "                                  Uses a Postgres pool of 10 connections",
    "  --postgres-import-resume        Import resume checkpoint rows into Postgres before workers start",
    "                                  Default: off",
    "  --resume-file <path>            Resume checkpoint file path",
    "                                  Default: <outDir>/hosting_check_resume.tsv",
    "  --no-resume                     Disable resume loading/writing",
    "  --db-list-file <path>           TSV input from DB (datasetVol, datasetNum, filename)",
    "  --all-files [path]              Load all files list (dataset, filename)",
    "                                  Default path: data/all_files.tsv",
    "  --deleted-only                  Query Postgres for deleted=true rows in --dataset and check only those files",
    "  --sha256                        Fetch full file via GET and compute SHA-256",
    "                                  Without this flag, fast HEAD checks are used",
    "",
    "Browser flags:",
    "  --camoufox                      Use Camoufox/Firefox launch mode",
    "  --camoufox-path <path>          Camoufox executable path",
    "  --camoufox-python <bin>         Python executable for node-camoufox server fallback",
    "  --browser-ws <ws://...>         Browser WebSocket endpoint",
    "  --browser-ws-list-file <path>   File with WS endpoints (one per line, # comments allowed)",
    "  --ws-windows-per-endpoint <n>   In WS-list tab mode, number of shared windows per endpoint",
    "                                  Default: 4",
    "  --browser-protocol <mode>       auto | cdp | webDriverBiDi",
    "",
    "Environment variables:",
    "  CHROME_PATH                     Chrome executable path",
    "  CAMOUFOX_PATH                   Camoufox executable path",
    "  CAMOUFOX_PYTHON                 Python executable for Camoufox server fallback",
    "  BROWSER_WS_ENDPOINT             Single WS endpoint fallback",
    "  BROWSER_WS_LIST_FILE            WS endpoints list file fallback",
    "  POSTGRES_CONNECTION_STRING     Postgres URL default for --postgres",
    "  .env                            Loaded for POSTGRES_CONNECTION_STRING when --postgres is enabled",
    "  DATABASE_URL                   Postgres URL fallback for --postgres",
    "  FINAL_RESULTS_PG_BATCH_SIZE    Postgres batch size default",
    "",
    "Examples:",
    "  node scripts/testing-2.ts --help",
    "  node scripts/testing-2.ts --dataset 9 --workers 4",
    "  node scripts/testing-2.ts --dataset 9 --deleted-only --postgres",
    "  node scripts/testing-2.ts --db-list-file data/deleted_files_from_db.tsv --sha256",
    "  node scripts/testing-2.ts --browser-ws-list-file ws_endpoints.txt --workers 6",
  ];
  console.log(lines.join("\n"));
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  if (args.includes("--help") || args.includes("-h")) {
    printHelp();
    return;
  }
  const positional: string[] = [];
  let datasetFilter: { datasetVol: string; datasetNum: number } | null = null;
  let skipDatasets = new Set<number>();
  let resumeEnabled = true;
  let resumeFileArg: string | null = null;
  let useCamoufox = false;
  let camoufoxPathArg: string | null = null;
  let camoufoxPythonArg: string | null = null;
  let browserWsArg: string | null = null;
  let browserWsListFileArg: string | null = null;
  let dbListFileArg: string | null = null;
  let allFilesArg: string | null = null;
  let deletedOnly = false;
  let wsWindowsPerEndpointArg: number | null = null;
  let browserProtocolArg: "auto" | "cdp" | "webDriverBiDi" = "auto";
  let workerCountArg: number | null = null;
  let parallelPerWorkerArg: number | null = null;
  let batchSizeArg: number | null = null;
  let minDelayMsArg: number | null = null;
  let maxDelayMsArg: number | null = null;
  let fastMinDelayMsArg: number | null = null;
  let fastMaxDelayMsArg: number | null = null;
  let workerStaggerMsArg: number | null = null;
  let postgresEnabled = false;
  let postgresUrlArg =
    process.env.POSTGRES_CONNECTION_STRING ||
    process.env.DATABASE_URL ||
    DEFAULT_POSTGRES_CONNECTION_STRING;
  let postgresBatchSizeArg = Number(
    process.env.FINAL_RESULTS_PG_BATCH_SIZE ?? DEFAULT_POSTGRES_BATCH_SIZE,
  );
  let postgresImportResume = false;
  let includeSha256 = false;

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
    if (arg === "--camoufox") {
      useCamoufox = true;
      continue;
    }
    if (arg === "--camoufox-path") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --camoufox-path");
      }
      camoufoxPathArg = value;
      useCamoufox = true;
      i += 1;
      continue;
    }
    if (arg === "--camoufox-python") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --camoufox-python");
      }
      camoufoxPythonArg = value;
      i += 1;
      continue;
    }
    if (arg === "--browser-ws") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --browser-ws");
      }
      browserWsArg = value;
      i += 1;
      continue;
    }
    if (arg === "--browser-ws-list-file") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --browser-ws-list-file");
      }
      browserWsListFileArg = value;
      i += 1;
      continue;
    }
    if (arg === "--ws-windows-per-endpoint") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --ws-windows-per-endpoint");
      }
      const parsed = Number.parseInt(value, 10);
      if (!Number.isInteger(parsed) || parsed < 1) {
        throw new Error(
          `Invalid --ws-windows-per-endpoint value "${value}"`,
        );
      }
      wsWindowsPerEndpointArg = parsed;
      i += 1;
      continue;
    }
    if (arg === "--db-list-file") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --db-list-file");
      }
      dbListFileArg = value;
      i += 1;
      continue;
    }
    if (arg === "--all-files") {
      const maybeValue = args[i + 1];
      if (maybeValue && !maybeValue.startsWith("-")) {
        allFilesArg = maybeValue;
        i += 1;
      } else {
        allFilesArg = "data/all_files.tsv";
      }
      continue;
    }
    if (arg === "--deleted-only") {
      deletedOnly = true;
      postgresEnabled = true;
      continue;
    }
    if (arg === "--browser-protocol") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --browser-protocol");
      }
      if (value === "auto" || value === "cdp" || value === "webDriverBiDi") {
        browserProtocolArg = value;
      } else {
        throw new Error(
          `Invalid --browser-protocol "${value}". Use auto|cdp|webDriverBiDi.`,
        );
      }
      i += 1;
      continue;
    }
    if (arg === "--no-resume") {
      resumeEnabled = false;
      continue;
    }
    if (arg === "--sha256") {
      includeSha256 = true;
      continue;
    }
    if (arg === "--workers") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --workers");
      }
      const parsed = Number.parseInt(value, 10);
      if (!Number.isInteger(parsed) || parsed < 1) {
        throw new Error(`Invalid --workers value "${value}"`);
      }
      workerCountArg = parsed;
      i += 1;
      continue;
    }
    if (arg === "--parallel-per-worker") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --parallel-per-worker");
      }
      const parsed = Number.parseInt(value, 10);
      if (!Number.isInteger(parsed) || parsed < 1) {
        throw new Error(`Invalid --parallel-per-worker value "${value}"`);
      }
      parallelPerWorkerArg = parsed;
      i += 1;
      continue;
    }
    if (arg === "--batch-size") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --batch-size");
      }
      const parsed = Number.parseInt(value, 10);
      if (!Number.isInteger(parsed) || parsed < 1) {
        throw new Error(`Invalid --batch-size value "${value}"`);
      }
      batchSizeArg = parsed;
      i += 1;
      continue;
    }
    if (arg === "--min-delay-ms") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --min-delay-ms");
      }
      const parsed = Number.parseInt(value, 10);
      if (!Number.isInteger(parsed) || parsed < 0) {
        throw new Error(`Invalid --min-delay-ms value "${value}"`);
      }
      minDelayMsArg = parsed;
      i += 1;
      continue;
    }
    if (arg === "--max-delay-ms") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --max-delay-ms");
      }
      const parsed = Number.parseInt(value, 10);
      if (!Number.isInteger(parsed) || parsed < 0) {
        throw new Error(`Invalid --max-delay-ms value "${value}"`);
      }
      maxDelayMsArg = parsed;
      i += 1;
      continue;
    }
    if (arg === "--fast-min-delay-ms") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --fast-min-delay-ms");
      }
      const parsed = Number.parseInt(value, 10);
      if (!Number.isInteger(parsed) || parsed < 0) {
        throw new Error(`Invalid --fast-min-delay-ms value "${value}"`);
      }
      fastMinDelayMsArg = parsed;
      i += 1;
      continue;
    }
    if (arg === "--fast-max-delay-ms") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --fast-max-delay-ms");
      }
      const parsed = Number.parseInt(value, 10);
      if (!Number.isInteger(parsed) || parsed < 0) {
        throw new Error(`Invalid --fast-max-delay-ms value "${value}"`);
      }
      fastMaxDelayMsArg = parsed;
      i += 1;
      continue;
    }
    if (arg === "--worker-stagger-ms") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --worker-stagger-ms");
      }
      const parsed = Number.parseInt(value, 10);
      if (!Number.isInteger(parsed) || parsed < 0) {
        throw new Error(`Invalid --worker-stagger-ms value "${value}"`);
      }
      workerStaggerMsArg = parsed;
      i += 1;
      continue;
    }
    if (arg === "--postgres") {
      postgresEnabled = true;
      continue;
    }
    if (arg === "--postgres-url") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --postgres-url");
      }
      postgresEnabled = true;
      postgresUrlArg = value;
      i += 1;
      continue;
    }
    if (arg === "--postgres-batch-size") {
      const value = args[i + 1];
      if (!value) {
        throw new Error("Missing value for --postgres-batch-size");
      }
      const parsed = Number.parseInt(value, 10);
      if (!Number.isInteger(parsed) || parsed < 1) {
        throw new Error(`Invalid --postgres-batch-size value "${value}"`);
      }
      postgresBatchSizeArg = parsed;
      i += 1;
      continue;
    }
    if (arg === "--postgres-import-resume") {
      postgresImportResume = true;
      continue;
    }
    positional.push(arg);
  }

  if (postgresEnabled && !postgresUrlArg.trim()) {
    const dotEnvPostgresUrl = await readDotEnvVar(
      path.resolve(".env"),
      "POSTGRES_CONNECTION_STRING",
    );
    if (dotEnvPostgresUrl && dotEnvPostgresUrl.trim()) {
      postgresUrlArg = dotEnvPostgresUrl.trim();
    }
  }

  const missingDir = positional[0] ?? "scraped_data/missing_files";
  const outDir = positional[1] ?? "scraped_data/hosting_check";
  const browserWsFromEnv = process.env.BROWSER_WS_ENDPOINT || null;
  const browserWsListPath =
    browserWsListFileArg || process.env.BROWSER_WS_LIST_FILE || null;
  const browserWsListEndpoints = browserWsListPath
    ? await loadWsEndpointsFromFile(path.resolve(browserWsListPath))
    : [];
  const browserWsEndpoints = [
    ...browserWsListEndpoints,
    ...(browserWsArg ? [browserWsArg] : []),
    ...(browserWsFromEnv ? [browserWsFromEnv] : []),
  ];
  const staticBrowserWsEndpoints = Array.from(new Set(browserWsEndpoints));
  let uniqueBrowserWsEndpoints = [...staticBrowserWsEndpoints];
  const hasWsEndpoints = uniqueBrowserWsEndpoints.length > 0;
  const workerCount =
    workerCountArg ?? (useCamoufox || hasWsEndpoints ? 4 : 14);
  const parallelPerWorker = parallelPerWorkerArg ?? 1;
  const effectiveWorkerCount = workerCount * parallelPerWorker;
  const camoufoxResetChunkSize = 1000;
  const slowDelayMinMs = minDelayMsArg ?? 150;
  const slowDelayMaxMs = maxDelayMsArg ?? 450;
  const fastDelayMinMs = fastMinDelayMsArg ?? 25;
  const fastDelayMaxMs = fastMaxDelayMsArg ?? 90;
  const defaultWorkerStaggerMs =
    useCamoufox || hasWsEndpoints
      ? Math.min(3000, Math.max(1200, Math.floor(effectiveWorkerCount * 40)))
      : 250;
  const workerStaggerMs = workerStaggerMsArg ?? defaultWorkerStaggerMs;
  if (slowDelayMinMs > slowDelayMaxMs) {
    throw new Error("--min-delay-ms must be <= --max-delay-ms");
  }
  if (fastDelayMinMs > fastDelayMaxMs) {
    throw new Error("--fast-min-delay-ms must be <= --fast-max-delay-ms");
  }
  const postgresBatchSize = Math.floor(postgresBatchSizeArg);
  if (!Number.isFinite(postgresBatchSize) || postgresBatchSize < 1) {
    throw new Error("--postgres-batch-size must be a positive integer");
  }
  const postgresSyncConfig: PostgresSyncConfig = {
    enabled: postgresEnabled,
    connectionString: postgresUrlArg.trim(),
    batchSize: postgresBatchSize,
  };
  if (postgresSyncConfig.enabled && !postgresSyncConfig.connectionString) {
    throw new Error(
      "Missing Postgres connection string. Use --postgres-url <url>, set POSTGRES_CONNECTION_STRING, or define POSTGRES_CONNECTION_STRING in .env.",
    );
  }
  if (deletedOnly && !datasetFilter) {
    throw new Error("--deleted-only requires --dataset <num|VOL00009>.");
  }
  if (deletedOnly && (dbListFileArg || allFilesArg)) {
    throw new Error(
      "Do not combine --deleted-only with --db-list-file or --all-files.",
    );
  }
  const postgresPool = postgresSyncConfig.enabled
    ? buildPostgresPool(
        postgresSyncConfig.connectionString,
        DEFAULT_POSTGRES_POOL_SIZE,
      )
    : null;
  const resumeFilePath = path.resolve(
    resumeFileArg ?? path.join(outDir, "hosting_check_resume.tsv"),
  );

  await fs.mkdir(outDir, { recursive: true });
  const runStartedAtIso = new Date().toISOString();
  const safeTs = runStartedAtIso.replace(/[:.]/g, "-");
  const changesDirPath = path.join(outDir, "changes");
  const postgresChangesPath = path.join(changesDirPath, `${safeTs}.jsonl`);
  let postgresChangesWriteChain: Promise<void> = Promise.resolve();
  let postgresChangesDbWriteChain: Promise<void> = Promise.resolve();

  async function enqueuePostgresChangeLogWrites(
    auditRows: PostgresBatchUpdateAuditRow[],
  ): Promise<void> {
    if (!postgresSyncConfig.enabled) return;
    const entries = toPostgresChangeLogEntries(auditRows);
    if (entries.length === 0) return;
    const lines = toPostgresChangeLogLines(entries);
    if (lines.length === 0) return;
    postgresChangesWriteChain = postgresChangesWriteChain.then(() =>
      fs.appendFile(postgresChangesPath, `${lines.join("\n")}\n`, "utf8"),
    );
    postgresChangesDbWriteChain = postgresChangesDbWriteChain.then(() =>
      insertPostgresChangeLogEntries(postgresPool!, runStartedAtIso, entries),
    );
    await Promise.all([postgresChangesWriteChain, postgresChangesDbWriteChain]);
  }

  if (postgresSyncConfig.enabled) {
    await ensurePostgresChangeLogTable(postgresPool!);
    await fs.mkdir(changesDirPath, { recursive: true });
    await fs.writeFile(postgresChangesPath, "", "utf8");
  }

  if (!resumeEnabled) {
    await fs.writeFile(
      resumeFilePath,
      "# dataset_num\tfilename\thosted\tstatus\tnote\tfinal_url\tsha256\tchecked_at\n",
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
      "# dataset_num\tfilename\thosted\tstatus\tnote\tfinal_url\tsha256\tchecked_at\n";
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

  let postgresQueuedCount = 0;
  let postgresSyncedCount = 0;
  if (
    postgresSyncConfig.enabled &&
    postgresImportResume &&
    resumeEnabled &&
    resumedResults.length > 0
  ) {
    const resumePostgresRows = buildPostgresRowsFromResumeResults(resumedResults);
    if (resumePostgresRows.length > 0) {
      postgresQueuedCount += resumePostgresRows.length;
      console.log(
        `Postgres resume import: syncing ${resumePostgresRows.length} checkpoint rows from ${resumeFilePath}`,
      );
      const resumeChunks: PostgresUpdateRow[][] = [];
      for (
        let i = 0;
        i < resumePostgresRows.length;
        i += postgresSyncConfig.batchSize
      ) {
        const chunk = resumePostgresRows.slice(
          i,
          i + postgresSyncConfig.batchSize,
        );
        resumeChunks.push(chunk);
      }

      const inFlightResume = new Set<Promise<void>>();
      const maxResumeConcurrency = DEFAULT_POSTGRES_POOL_SIZE;
      for (const chunk of resumeChunks) {
        let taskPromise: Promise<void>;
        taskPromise = syncPostgresBatch(
          postgresSyncConfig,
          chunk,
          postgresPool!,
        )
          .then(async (auditRows) => {
            postgresSyncedCount += auditRows.length;
            await enqueuePostgresChangeLogWrites(auditRows);
            logPostgresBatchAuditRows(auditRows);
            if (auditRows.length !== chunk.length) {
              console.log(
                `Postgres sync note: matched ${auditRows.length}/${chunk.length} rows in this batch`,
              );
            }
            console.log(
              `Postgres sync progress: ${postgresSyncedCount}/${postgresQueuedCount}`,
            );
          })
          .finally(() => {
            inFlightResume.delete(taskPromise);
          });
        inFlightResume.add(taskPromise);
        if (inFlightResume.size >= maxResumeConcurrency) {
          await Promise.race(inFlightResume);
        }
      }
      await Promise.all(inFlightResume);
    }
  } else if (
    postgresSyncConfig.enabled &&
    resumeEnabled &&
    resumedResults.length > 0
  ) {
    console.log(
      `Postgres resume import skipped (use --postgres-import-resume to enable): ${resumedResults.length} checkpoint rows loaded from ${resumeFilePath}`,
    );
  }

  if (dbListFileArg && allFilesArg) {
    throw new Error("Use only one of --db-list-file or --all-files");
  }
  let tasks = deletedOnly
    ? await buildTasksFromPostgresDeleted(
        postgresPool!,
        datasetFilter!.datasetNum,
      )
    : dbListFileArg
      ? await buildTasksFromDbListFile(path.resolve(dbListFileArg))
      : allFilesArg
        ? await buildTasksFromAllFilesFile(path.resolve(allFilesArg))
        : await buildTasks(missingDir);
  if (deletedOnly) {
    console.log(
      `Deleted-only mode: loaded ${tasks.length} deleted DB rows for dataset ${datasetFilter!.datasetVol}`,
    );
  }
  if (datasetFilter) {
    tasks = tasks.filter(
      (task) => task.datasetNum === datasetFilter.datasetNum,
    );
  }
  if (skipDatasets.size > 0) {
    tasks = tasks.filter((task) => !skipDatasets.has(task.datasetNum));
  }
  if (resumeEnabled && completedKeys.size > 0) {
    const needsHashKeys = includeSha256
      ? new Set(
          resumedResults
            .filter(
              (r) =>
                r.hosted === true &&
                r.status === 200 &&
                (!r.sha256 || r.sha256.trim().length === 0),
            )
            .map((r) => taskKey(r.datasetNum, r.filename)),
        )
      : new Set<string>();

    tasks = tasks.filter((task) => {
      const key = taskKey(task.datasetNum, task.filename);
      if (!completedKeys.has(key)) return true;
      if (includeSha256 && needsHashKeys.has(key)) return true;
      return false;
    });
  }

  if (tasks.length === 0) {
    if (resumeEnabled && resumedResults.length > 0) {
      await writeOutputs(
        outDir,
        resumedResults,
        includeSha256,
        effectiveWorkerCount,
      );
      await fs.unlink(resumeFilePath).catch((error) => {
        if ((error as NodeJS.ErrnoException)?.code !== "ENOENT") {
          throw error;
        }
      });
      console.log(
        `No pending tasks. Rebuilt outputs from resume state: ${resumeFilePath}`,
      );
      return;
    }
    if (datasetFilter) {
      console.log(
        `No file entries found in ${
          dbListFileArg
            ? path.resolve(dbListFileArg)
            : allFilesArg
              ? path.resolve(allFilesArg)
              : missingDir
        } for dataset ${datasetFilter.datasetVol}`,
      );
    } else {
      console.log(
        `No file entries found in ${
          dbListFileArg
            ? path.resolve(dbListFileArg)
            : allFilesArg
              ? path.resolve(allFilesArg)
              : missingDir
        }`,
      );
    }
    return;
  }

  const liveLogPath = path.join(outDir, `hosting_check_live_${safeTs}.log`);
  await fs.writeFile(
    liveLogPath,
    [
      `# started_at=${runStartedAtIso}`,
      "# timestamp\tworker\tws_endpoint\tdataset\tfilename\thosted\tstatus\tnote\turl\tsha256",
    ].join("\n") + "\n",
    "utf8",
  );

  let writeChain: Promise<void> = Promise.resolve();
  let postgresWriteChain: Promise<void> = Promise.resolve();
  let liveLogBuffer: string[] = [];
  let resumeBuffer: string[] = [];
  let postgresBuffer: PostgresUpdateRow[] = [];
  const writeBufferFlushSize = 25;

  function enqueueResultWrites(
    result: CheckResult,
    workerId: number,
    workerWsEndpoint: string,
  ): void {
    liveLogBuffer.push(
      [
        new Date().toISOString(),
        String(workerId),
        workerWsEndpoint,
        result.datasetVol,
        result.filename,
        String(result.hosted),
        String(result.status ?? "null"),
        result.note.replace(/\s+/g, " "),
        result.finalUrl,
        result.sha256 ?? "",
      ].join("\t"),
    );
    resumeBuffer.push(serializeCheckpointResult(result));
    if (postgresSyncConfig.enabled && isPostgresSyncEligibleResult(result)) {
      const postgresRow = toPostgresUpdateRow(result);
      if (postgresRow) {
        postgresBuffer.push(postgresRow);
        postgresQueuedCount += 1;
        if (postgresBuffer.length >= postgresSyncConfig.batchSize) {
          void flushPostgresBuffer();
        }
      }
    }
    if (
      liveLogBuffer.length >= writeBufferFlushSize ||
      resumeBuffer.length >= writeBufferFlushSize
    ) {
      void flushWriteBuffers();
    }
  }

  async function flushPostgresBuffer(force = false): Promise<void> {
    if (!postgresSyncConfig.enabled) return;
    if (postgresBuffer.length === 0) {
      if (force) {
        await postgresWriteChain;
      }
      return;
    }
    if (!force && postgresBuffer.length < postgresSyncConfig.batchSize) {
      return;
    }

    const enqueuePostgresChunk = (chunk: PostgresUpdateRow[]): void => {
      postgresWriteChain = postgresWriteChain.then(async () => {
        const auditRows = await syncPostgresBatch(
          postgresSyncConfig,
          chunk,
          postgresPool!,
        );
        postgresSyncedCount += auditRows.length;
        await enqueuePostgresChangeLogWrites(auditRows);
        logPostgresBatchAuditRows(auditRows);
        if (auditRows.length !== chunk.length) {
          console.log(
            `Postgres sync note: matched ${auditRows.length}/${chunk.length} rows in this batch`,
          );
        }
        console.log(
          `Postgres sync progress: ${postgresSyncedCount}/${postgresQueuedCount}`,
        );
      });
    };

    if (force) {
      while (postgresBuffer.length > 0) {
        const chunk = postgresBuffer.slice(0, postgresSyncConfig.batchSize);
        postgresBuffer = postgresBuffer.slice(chunk.length);
        enqueuePostgresChunk(chunk);
      }
      await postgresWriteChain;
      return;
    }

    const chunk = postgresBuffer.slice(0, postgresSyncConfig.batchSize);
    postgresBuffer = postgresBuffer.slice(chunk.length);
    enqueuePostgresChunk(chunk);
  }

  async function flushWriteBuffers(force = false): Promise<void> {
    if (liveLogBuffer.length === 0 && resumeBuffer.length === 0) {
      if (force) {
        await writeChain;
      }
      return;
    }

    const liveChunk = liveLogBuffer.join("\n");
    const resumeChunk = resumeBuffer.join("\n");
    liveLogBuffer = [];
    resumeBuffer = [];

    writeChain = writeChain.then(async () => {
      if (liveChunk.length > 0) {
        await fs.appendFile(liveLogPath, `${liveChunk}\n`, "utf8");
      }
      if (resumeChunk.length > 0) {
        await fs.appendFile(resumeFilePath, `${resumeChunk}\n`, "utf8");
      }
    });

    if (force) {
      await writeChain;
    }
  }

  console.log(
    `Checking ${tasks.length} files with ${workerCount} workers x ${parallelPerWorker} slots (${effectiveWorkerCount} concurrent pages)${datasetFilter ? ` (dataset ${datasetFilter.datasetVol})` : ""}${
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
  console.log(
    `Worker startup stagger: ${workerStaggerMs}ms${
      workerStaggerMsArg === null ? " (default)" : " (override)"
    }`,
  );
  if (
    (useCamoufox || hasWsEndpoints) &&
    effectiveWorkerCount >= 12 &&
    workerStaggerMs < 1000
  ) {
    console.warn(
      `Warning: startup stagger ${workerStaggerMs}ms may trigger Akamai with ${effectiveWorkerCount} concurrent WS/Camoufox workers.`,
    );
  }
  if (postgresSyncConfig.enabled) {
    console.log(
      `Postgres sync enabled: batchSize=${postgresSyncConfig.batchSize} filter=(ok-pdf|404 not-found)`,
    );
    console.log(`Postgres changes log: ${postgresChangesPath}`);
    console.log("Postgres changes table: public.files_change_log");
  }

  if (browserWsListPath && uniqueBrowserWsEndpoints.length === 0) {
    throw new Error(
      `No WebSocket endpoints found in ${path.resolve(browserWsListPath)}`,
    );
  }
  const camoufoxPath = camoufoxPathArg || process.env.CAMOUFOX_PATH || null;
  const camoufoxPythonBin =
    camoufoxPythonArg || process.env.CAMOUFOX_PYTHON || "python";
  let managedCamoufoxServer: CamoufoxServerProcess | null = null;

  async function ensureManagedCamoufoxWsEndpoint(): Promise<string | null> {
    if (!useCamoufox || camoufoxPath) {
      return null;
    }
    if (uniqueBrowserWsEndpoints.length > 0) {
      return uniqueBrowserWsEndpoints[0];
    }
    if (browserProtocolArg === "cdp") {
      throw new Error(
        "Camoufox server fallback requires --browser-protocol auto|webDriverBiDi.",
      );
    }
    if (!managedCamoufoxServer) {
      managedCamoufoxServer = new CamoufoxServerProcess({
        pythonBin: camoufoxPythonBin,
        startTimeoutMs: CAMOUFOX_SERVER_START_TIMEOUT_MS,
        headless: false,
        geoip: true,
        humanize: true,
        showcursor: true,
        blockImages: false,
        mainWorldEval: true,
        debug: false,
      });
      const endpoint = await managedCamoufoxServer.start();
      uniqueBrowserWsEndpoints = [endpoint];
      console.log(`Camoufox server started via python at ${endpoint}`);
    }
    return uniqueBrowserWsEndpoints[0] ?? null;
  }

  async function resetManagedCamoufoxServer(): Promise<void> {
    if (!managedCamoufoxServer) return;
    await managedCamoufoxServer.stop().catch(() => undefined);
    managedCamoufoxServer = null;
    uniqueBrowserWsEndpoints = [...staticBrowserWsEndpoints];
  }

  const browserWsEndpoint =
    uniqueBrowserWsEndpoints.length > 0 ? uniqueBrowserWsEndpoints[0] : null;
  if (
    browserWsEndpoint &&
    browserProtocolArg !== "auto" &&
    browserProtocolArg !== "webDriverBiDi"
  ) {
    throw new Error(
      "--browser-ws with Camoufox must use --browser-protocol auto|webDriverBiDi.",
    );
  }
  if (browserWsEndpoint) {
    const wsCounts = uniqueBrowserWsEndpoints.map((endpoint, idx) => {
      const base = Math.floor(
        effectiveWorkerCount / uniqueBrowserWsEndpoints.length,
      );
      const extra =
        idx < effectiveWorkerCount % uniqueBrowserWsEndpoints.length ? 1 : 0;
      return `${base + extra} -> ${endpoint}`;
    });
    console.log("Using browser WebSocket endpoint pool:");
    for (const item of wsCounts) {
      console.log(`  ${item}`);
    }
    useCamoufox = true;
  }

  const useWsTabsMode = Boolean(browserWsListPath);
  const sharedWindowsPerWsEndpoint = wsWindowsPerEndpointArg ?? 4;

  function getWsEndpointForWorker(workerId: number): string | null {
    if (uniqueBrowserWsEndpoints.length === 0) return null;
    const index = (workerId - 1) % uniqueBrowserWsEndpoints.length;
    return uniqueBrowserWsEndpoints[index];
  }

  const launchOptions = useCamoufox
    ? {
        headless: false as const,
        protocolTimeout: 240000,
        executablePath: camoufoxPath || undefined,
        browser: "firefox" as const,
      }
    : {
        headless: false as const,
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
      };

  type WorkerSession = {
    page: Page;
    close: () => Promise<void>;
  };

  const sharedPwBrowserByEndpoint = new Map<string, Promise<any>>();
  const sharedPwContextByEndpointWindow = new Map<string, Promise<any>>();

  async function closeSharedWsResources(): Promise<void> {
    for (const contextPromise of sharedPwContextByEndpointWindow.values()) {
      const context = await contextPromise;
      await context.close().catch(() => undefined);
    }
    sharedPwContextByEndpointWindow.clear();

    for (const browserPromise of sharedPwBrowserByEndpoint.values()) {
      const browser = await browserPromise;
      await browser.close().catch(() => undefined);
    }
    sharedPwBrowserByEndpoint.clear();
  }

  function endpointWindowKey(endpoint: string, windowIndex: number): string {
    return `${endpoint}@@window${windowIndex}`;
  }

  function getWorkerEndpointWindowIndex(workerId: number): number {
    if (uniqueBrowserWsEndpoints.length === 0) return 0;
    const localIndex = Math.floor((workerId - 1) / uniqueBrowserWsEndpoints.length);
    return localIndex % sharedWindowsPerWsEndpoint;
  }

  async function getSharedWsContext(
    endpoint: string,
    windowIndex: number,
  ): Promise<any> {
    const key = endpointWindowKey(endpoint, windowIndex);
    if (!sharedPwContextByEndpointWindow.has(key)) {
      const contextPromise = (async () => {
        let browserPromise = sharedPwBrowserByEndpoint.get(endpoint);
        if (!browserPromise) {
          browserPromise = playwrightFirefox.connect(endpoint, {
            timeout: 240000,
          });
          sharedPwBrowserByEndpoint.set(endpoint, browserPromise);
        }
        const browser = await browserPromise;
        const context = await browser.newContext();
        return context;
      })();
      sharedPwContextByEndpointWindow.set(key, contextPromise);
    }
    return sharedPwContextByEndpointWindow.get(key)!;
  }

  async function createWorkerSession(workerId: number): Promise<WorkerSession> {
    await ensureManagedCamoufoxWsEndpoint();
    const workerWsEndpoint = getWsEndpointForWorker(workerId);
    if (workerWsEndpoint) {
      if (useWsTabsMode) {
        const windowIndex = getWorkerEndpointWindowIndex(workerId);
        console.log(
          `Worker ${workerId} opening tab on WS endpoint: ${workerWsEndpoint} (window ${windowIndex + 1}/${sharedWindowsPerWsEndpoint})`,
        );
        const pwContext = await getSharedWsContext(
          workerWsEndpoint,
          windowIndex,
        );
        const pwPage = await pwContext.newPage();
        pwPage.setDefaultTimeout(30000);
        await configurePageFingerprint(pwPage as unknown as Page, true);
        return {
          page: pwPage as unknown as Page,
          close: async () => {
            await pwPage.close().catch(() => undefined);
          },
        };
      } else {
        console.log(
          `Worker ${workerId} connecting to browser WS: ${workerWsEndpoint}`,
        );
        const pwBrowser = await playwrightFirefox.connect(workerWsEndpoint, {
          timeout: 240000,
        });
        const pwContext = await pwBrowser.newContext();
        const pwPage = await pwContext.newPage();
        pwPage.setDefaultTimeout(30000);
        await configurePageFingerprint(pwPage as unknown as Page, true);
        return {
          page: pwPage as unknown as Page,
          close: async () => {
            await pwContext.close().catch(() => undefined);
            await pwBrowser.close().catch(() => undefined);
          },
        };
      }
    }

    const workerBrowser = await puppeteer.launch(launchOptions);
    const page = await workerBrowser.newPage();
    page.setDefaultTimeout(30000);
    await configurePageFingerprint(page, useCamoufox);
    return {
      page,
      close: async () => {
        await workerBrowser.close().catch(() => undefined);
      },
    };
  }

  let nextIndex = 0;
  let completed = 0;
  const runStartedAtMs = Date.now();

  async function workerLoop(
    workerId: number,
    stopIndexExclusive: number,
    onStartupWarmupReady?: () => void,
  ): Promise<void> {
    let startupWarmupReadySignaled = false;
    const signalStartupWarmupReady = (): void => {
      if (startupWarmupReadySignaled) return;
      startupWarmupReadySignaled = true;
      onStartupWarmupReady?.();
    };

    const workerWsEndpoint = getWsEndpointForWorker(workerId) || "";
    let session: WorkerSession | null = null;
    let workerCompleted = 0;
    const workerStartedAtMs = Date.now();

    try {
      session = await createWorkerSession(workerId);
      const page = session.page;
      console.log(`Worker ${workerId} window ready and starting.`);

      while (!(await runEpsteinStartupProcedure(page, workerId))) {
        await sleep(2000);
      }
      console.log(`Worker ${workerId} startup entry flow complete.`);
      signalStartupWarmupReady();

      while (true) {
        const index = nextIndex;
        nextIndex += 1;
        if (index >= stopIndexExclusive) {
          signalStartupWarmupReady();
          return;
        }

        const task = tasks[index];
        await simulateHumanInteraction(page);

        let result = await checkHosted(task, page, includeSha256);
        if (
          result.note === "AKAMAI-BLOCKED" ||
          result.note === "clicked-not-a-robot" ||
          result.note === "clicked-age-yes"
        ) {
          result = await checkHosted(task, page, includeSha256);
        }
        if (isSessionGateRedirect(result)) {
          console.warn(
            `Worker ${workerId} hit session gate (status=${String(
              result.status,
            )}, url=${result.finalUrl}). Re-running entry flow...`,
          );
          let entryReady = false;
          for (let entryAttempt = 0; entryAttempt < 3; entryAttempt++) {
            if (await runEpsteinStartupProcedure(page, workerId)) {
              entryReady = true;
              break;
            }
            await sleep(2000);
          }
          if (entryReady) {
            result = await checkHosted(task, page, includeSha256);
          }
        }

        enqueueResultWrites(result, workerId, workerWsEndpoint);

        const delayMs = shouldApplySlowDelay(result)
          ? randomInt(slowDelayMinMs, slowDelayMaxMs)
          : randomInt(fastDelayMinMs, fastDelayMaxMs);
        await sleep(delayMs);

        completed += 1;
        workerCompleted += 1;
        if (completed % 100 === 0 || completed === tasks.length) {
          const elapsedMinutes = Math.max(
            (Date.now() - runStartedAtMs) / 60000,
            1 / 60,
          );
          const workerElapsedSeconds = Math.max(
            (Date.now() - workerStartedAtMs) / 1000,
            1,
          );
          const workerFilesPerSecond = workerCompleted / workerElapsedSeconds;
          const filesPerMinute = completed / elapsedMinutes;
          const remaining = tasks.length - completed;
          const etaMinutes =
            filesPerMinute > 0 ? remaining / filesPerMinute : Infinity;
          console.log(
            `Progress: ${completed}/${tasks.length} (worker ${workerId}) | ${filesPerMinute.toFixed(1)} files/min | worker files/s ${workerFilesPerSecond.toFixed(2)} | ETA ${formatEta(etaMinutes)}`,
          );
        }
      }
    } finally {
      signalStartupWarmupReady();
      await session?.close();
    }
  }

  async function startWorkersSequentially(
    stopIndexExclusive: number,
  ): Promise<Promise<void>[]> {
    const running: Promise<void>[] = [];
    for (let i = 0; i < effectiveWorkerCount; i++) {
      let startupReadyResolver: (() => void) | null = null;
      const startupReadyPromise = new Promise<void>((resolve) => {
        startupReadyResolver = resolve;
      });
      const workerPromise = workerLoop(i + 1, stopIndexExclusive, () => {
        startupReadyResolver?.();
      });
      running.push(workerPromise);
      if (i < effectiveWorkerCount - 1) {
        await startupReadyPromise;
      }
      if (i < effectiveWorkerCount - 1 && workerStaggerMs > 0) {
        await sleep(workerStaggerMs);
      }
    }
    return running;
  }

  const shouldCycleCamoufoxWorkers = useCamoufox;
  try {
    while (nextIndex < tasks.length) {
      const stopIndexExclusive = shouldCycleCamoufoxWorkers
        ? Math.min(tasks.length, nextIndex + camoufoxResetChunkSize)
        : tasks.length;
      const chunkStart = nextIndex + 1;
      const chunkEnd = stopIndexExclusive;
      const isChunked = shouldCycleCamoufoxWorkers && tasks.length > camoufoxResetChunkSize;
      if (isChunked) {
        console.log(
          `Camoufox worker cycle starting for files ${chunkStart}-${chunkEnd} of ${tasks.length}.`,
        );
      }

      const runningWorkers = await startWorkersSequentially(stopIndexExclusive);
      await Promise.all(runningWorkers);

      await flushWriteBuffers(true);
      await flushPostgresBuffer(true);
      await closeSharedWsResources();

      if (nextIndex < tasks.length && shouldCycleCamoufoxWorkers) {
        console.log(
          `Camoufox cycle completed at ${nextIndex}/${tasks.length}. Restarting server and workers to reset markers...`,
        );
        await resetManagedCamoufoxServer();
      }
    }
    liveLogBuffer.push(`# completed_at=${new Date().toISOString()}`);
  } finally {
    await flushWriteBuffers(true);
    await flushPostgresBuffer(true);
    await closeSharedWsResources();
    await resetManagedCamoufoxServer();
    await postgresPool?.end?.().catch(() => undefined);
  }

  const { results: finalResults } = await loadResumeCheckpoint(resumeFilePath);
  await writeOutputs(outDir, finalResults, includeSha256, effectiveWorkerCount);
  if (postgresSyncConfig.enabled) {
    console.log(`Postgres sync complete: synced=${postgresSyncedCount}`);
  }
  await fs.unlink(resumeFilePath).catch((error) => {
    if ((error as NodeJS.ErrnoException)?.code !== "ENOENT") {
      throw error;
    }
  });
  console.log(`Done. Output written to ${outDir}`);
}

main().catch((error) => {
  console.error("Fatal error:", error);
  process.exit(1);
});
