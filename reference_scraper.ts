import { chromium, firefox } from "playwright";
import type { Browser, BrowserContext, Page } from "playwright";
import * as fs from "fs/promises";
import * as readline from "readline";
import { createReadStream } from "fs";
import * as path from "path";

interface FileItem {
  id: string;
  filename: string;
  url: string;
  dataset: number | null;
  sourceKey: string;
  sourceLabel: string;
  page: number;
  timestamp: string;
}

interface ScrapeTarget {
  key: string;
  label: string;
  listingBaseUrl: string;
  legacyDatasetNumber?: number;
}

interface TargetInfo {
  key: string;
  label: string;
  listingBaseUrl: string;
  legacyDatasetNumber?: number;
  totalPages: number;
  files: FileItem[];
}

interface SessionState {
  startTime: string;
  completedTargetKeys: string[];
  allTargets: TargetInfo[];
}

const SESSION_FILE = ".scraper_session.json";
const DEBUG =
  process.argv.includes("--debug") || process.env.SCRAPER_DEBUG === "1";
const USER_AGENTS = [
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.0.0 Safari/537.36",
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36",
  "Mozilla/5.0 (Macintosh; Intel Mac OS X 13_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.0.0 Safari/537.36",
];
const SCRAPE_TARGETS: ScrapeTarget[] = [
  ...Array.from({ length: 12 }, (_, idx) => {
    const datasetNum = idx + 1;
    return {
      key: `dataset_${datasetNum}`,
      label: `Dataset ${datasetNum}`,
      listingBaseUrl: `https://www.justice.gov/epstein/doj-disclosures/data-set-${datasetNum}-files`,
      legacyDatasetNumber: datasetNum,
    };
  }),
  {
    key: "court_records_v_maxwell_no_115_cv_07433_sdny_2015",
    label: "Court records v Maxwell (1:15-cv-07433 SDNY 2015)",
    listingBaseUrl:
      "https://www.justice.gov/epstein/doj-disclosures/court-records-v-maxwell-no-115-cv-07433-sdny-2015",
  },
];

interface CliTargetInput {
  url: string;
  key?: string;
  label?: string;
}

interface RuntimeConfig {
  workerCount: number;
  wsWorkerListPath: string | null;
  targetUrlListPath: string | null;
}

function slugifyKey(value: string): string {
  return value
    .toLowerCase()
    .replace(/^https?:\/\//, "")
    .replace(/[^a-z0-9]+/g, "_")
    .replace(/^_+|_+$/g, "")
    .slice(0, 120);
}

function parseCliTargetInputs(argv: string[]): CliTargetInput[] {
  const parsed: CliTargetInput[] = [];

  for (let i = 2; i < argv.length; i++) {
    const token = argv[i];
    if (token !== "--target-url") continue;

    const raw = argv[i + 1];
    if (!raw || raw.startsWith("--")) {
      throw new Error("Missing value for --target-url");
    }
    i += 1;

    const parts = raw.split("|");
    const url = parts[0]?.trim();
    const key = parts[1]?.trim() || undefined;
    const label = parts[2]?.trim() || undefined;
    if (!url) {
      throw new Error(`Invalid --target-url value: "${raw}"`);
    }
    parsed.push({ url, key, label });
  }

  return parsed;
}

function parseRuntimeConfig(argv: string[]): RuntimeConfig {
  let workerCount = 14;
  let wsWorkerListPath: string | null = null;
  let targetUrlListPath: string | null = null;

  for (let i = 2; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "--workers") {
      const value = argv[i + 1];
      if (!value || value.startsWith("--")) {
        throw new Error("Missing value for --workers");
      }
      const parsed = Number.parseInt(value, 10);
      if (!Number.isInteger(parsed) || parsed < 1) {
        throw new Error(`Invalid --workers value "${value}"`);
      }
      workerCount = parsed;
      i += 1;
      continue;
    }

    if (arg === "--ws-worker-list") {
      const value = argv[i + 1];
      if (!value || value.startsWith("--")) {
        throw new Error("Missing value for --ws-worker-list");
      }
      wsWorkerListPath = value;
      i += 1;
      continue;
    }
    if (arg === "--target-url-list") {
      const value = argv[i + 1];
      if (!value || value.startsWith("--")) {
        throw new Error("Missing value for --target-url-list");
      }
      targetUrlListPath = value;
      i += 1;
      continue;
    }
  }

  return { workerCount, wsWorkerListPath, targetUrlListPath };
}

async function loadWsEndpointsFromFile(filePath: string): Promise<string[]> {
  const endpoints: string[] = [];
  const rl = readline.createInterface({
    input: createReadStream(filePath, { encoding: "utf8" }),
    crlfDelay: Infinity,
  });

  for await (const rawLine of rl) {
    const line = rawLine.trim();
    if (!line || line.startsWith("#")) continue;
    endpoints.push(line);
  }

  const deduped = Array.from(new Set(endpoints));
  if (deduped.length === 0) {
    throw new Error(
      `No WebSocket endpoints found in ${path.resolve(filePath)}`,
    );
  }
  return deduped;
}

async function loadTargetUrlInputsFromFile(
  filePath: string,
): Promise<CliTargetInput[]> {
  const inputs: CliTargetInput[] = [];
  const rl = readline.createInterface({
    input: createReadStream(filePath, { encoding: "utf8" }),
    crlfDelay: Infinity,
  });

  for await (const rawLine of rl) {
    const line = rawLine.trim();
    if (!line || line.startsWith("#")) continue;

    const parts = line.split("|");
    const url = parts[0]?.trim();
    const key = parts[1]?.trim() || undefined;
    const label = parts[2]?.trim() || undefined;
    if (!url) continue;
    inputs.push({ url, key, label });
  }

  if (inputs.length === 0) {
    throw new Error(`No target URLs found in ${path.resolve(filePath)}`);
  }

  return inputs;
}

function buildTargetsFromCliInputs(inputs: CliTargetInput[]): ScrapeTarget[] {
  return inputs.map((input, idx) => {
    let parsedUrl: URL;
    try {
      parsedUrl = new URL(input.url);
    } catch {
      throw new Error(`Invalid --target-url URL: "${input.url}"`);
    }

    const defaultKey = slugifyKey(`${parsedUrl.pathname}_${idx + 1}`);
    const key = slugifyKey(input.key || defaultKey || `target_${idx + 1}`);
    const label =
      input.label ||
      parsedUrl.pathname
        .split("/")
        .filter(Boolean)
        .at(-1)
        ?.replace(/[-_]+/g, " ") ||
      `Target ${idx + 1}`;

    return {
      key,
      label,
      listingBaseUrl: `${parsedUrl.origin}${parsedUrl.pathname}`,
    };
  });
}

function debugLog(message: string): void {
  if (DEBUG) {
    console.log(`[DEBUG] ${message}`);
  }
}

function randomInt(min: number, max: number): number {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

async function clickNotRobotButton(page: Page): Promise<boolean> {
  return page
    .evaluate(() => {
      const textPattern = /i\s*(am|'?m)\s*not\s*a\s*robot/i;
      const candidates = Array.from(
        document.querySelectorAll(
          "button, a, input[type='button'], input[type='submit']",
        ),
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
    })
    .catch(() => false);
}

async function clickAgeYesButton(page: Page): Promise<boolean> {
  return page
    .evaluate(() => {
      const button = document.querySelector(
        "button#age-button-yes",
      ) as HTMLButtonElement | null;
      if (button) {
        button.click();
        return true;
      }
      return false;
    })
    .catch(() => false);
}

async function clickGoToDojDisclosuresButton(page: Page): Promise<boolean> {
  return page
    .evaluate(() => {
      const textPattern = /go\s+to\s+doj\s+disclosures/i;
      const candidates = Array.from(
        document.querySelectorAll(
          "a, button, input[type='button'], input[type='submit']",
        ),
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
    })
    .catch(() => false);
}

async function runEpsteinStartupProcedure(
  page: Page,
  workerId: number,
): Promise<boolean> {
  try {
    await page.goto("https://www.justice.gov/epstein", {
      waitUntil: "domcontentloaded",
      timeout: 45000,
    });

    await sleep(randomInt(1000, 2500));
    const clickedRobotOnEntry = await clickNotRobotButton(page);
    if (clickedRobotOnEntry) await sleep(3000);

    const clickedAgeYes = await clickAgeYesButton(page);
    if (!clickedAgeYes) return false;
    await sleep(randomInt(250, 700));

    const clickedGoToDisclosures = await clickGoToDojDisclosuresButton(page);
    if (!clickedGoToDisclosures) return false;
    await sleep(randomInt(400, 1000));

    const clickedRobotAfterDisclosures = await clickNotRobotButton(page);
    if (clickedRobotAfterDisclosures) await sleep(3000);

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

function buildPaginatedUrl(baseUrl: string, pageNum: number): string {
  const url = new URL(baseUrl);
  url.searchParams.set("page", String(Math.max(0, pageNum)));
  return url.toString();
}

function extractIdFromItem(filename: string, href: string): string {
  const text = decodeURIComponent(String(filename || "").trim());
  const decodedHref = decodeURIComponent(String(href || "").trim());

  const textMatch = text.match(/\bEFTA\d+\b/i);
  if (textMatch) return textMatch[0].toUpperCase();

  const hrefMatch = decodedHref.match(/\bEFTA\d+\b/i);
  if (hrefMatch) return hrefMatch[0].toUpperCase();

  const leafMatch = decodedHref.match(/\/([^/?#]+?)(?:\.[a-z0-9]{2,8})?(?:[?#].*)?$/i);
  if (leafMatch?.[1]) return leafMatch[1].trim().toUpperCase();

  return text || decodedHref;
}

type ConsoleMethod = "log" | "warn" | "error";

class RunLogger {
  private entries: string[] = [];
  private originals: Partial<Record<ConsoleMethod, (...args: any[]) => void>> =
    {};
  private active = false;

  start(): void {
    if (this.active) return;
    this.active = true;

    (["log", "warn", "error"] as ConsoleMethod[]).forEach((method) => {
      this.originals[method] = console[method].bind(console);
      console[method] = (...args: any[]) => {
        const timestamp = new Date().toISOString();
        const message = args.map((arg) => this.formatArg(arg)).join(" ");
        this.entries.push(
          `[${timestamp}] [${method.toUpperCase()}] ${message}`,
        );
        this.originals[method]?.(...args);
      };
    });
  }

  stop(): void {
    if (!this.active) return;

    (["log", "warn", "error"] as ConsoleMethod[]).forEach((method) => {
      if (this.originals[method]) {
        console[method] = this.originals[method]!;
      }
    });
    this.active = false;
  }

  async flushToFile(outputDir: string, isoTimestamp: string): Promise<string> {
    const safeTimestamp = isoTimestamp.replace(/[:.]/g, "-");
    const logFilename = path.join(outputDir, `runlog_${safeTimestamp}.log`);
    await fs.mkdir(outputDir, { recursive: true });
    await fs.writeFile(logFilename, this.entries.join("\n") + "\n", "utf-8");
    return logFilename;
  }

  private formatArg(arg: unknown): string {
    if (arg instanceof Error) {
      return arg.stack || arg.message;
    }
    if (typeof arg === "string") {
      return arg;
    }
    try {
      return JSON.stringify(arg);
    } catch {
      return String(arg);
    }
  }
}

function getReadlineInterface(): readline.Interface {
  return readline.createInterface({
    input: process.stdin,
    output: process.stdout,
  });
}

async function question(prompt: string): Promise<string> {
  return new Promise((resolve) => {
    const rl = getReadlineInterface();
    rl.question(prompt, (answer) => {
      rl.close();
      resolve(answer.toLowerCase());
    });
  });
}

async function loadSessionIfExists(): Promise<SessionState | null> {
  try {
    const data = await fs.readFile(SESSION_FILE, "utf-8");
    return JSON.parse(data);
  } catch {
    return null;
  }
}

async function saveSession(state: SessionState): Promise<void> {
  await fs.writeFile(SESSION_FILE, JSON.stringify(state, null, 2));
}

async function deleteSessionFile(): Promise<void> {
  try {
    await fs.unlink(SESSION_FILE);
  } catch {
    // Ignore if file doesn't exist
  }
}

class PagePool {
  private workers: Array<{ page: Page; close: () => Promise<void> }> = [];
  private available: Page[] = [];
  private inUse: Set<Page> = new Set();
  private waiting: ((page: Page) => void)[] = [];
  private readonly poolSize: number;
  private readonly createWorkerPage: (
    workerIndex: number,
  ) => Promise<{ page: Page; close: () => Promise<void> }>;

  constructor(
    poolSize: number,
    createWorkerPage: (
      workerIndex: number,
    ) => Promise<{ page: Page; close: () => Promise<void> }>,
  ) {
    this.poolSize = poolSize;
    this.createWorkerPage = createWorkerPage;
  }

  async initialize(): Promise<void> {
    for (let i = 0; i < this.poolSize; i++) {
      const worker = await this.createWorkerPage(i);
      const page = worker.page;
      page.setDefaultTimeout(30000);
      this.workers.push(worker);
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
    await Promise.all(
      this.workers.map((worker) =>
        worker.close().catch(() => undefined),
      ),
    );
    this.workers = [];
    this.available = [];
    this.inUse.clear();
  }
}

async function getMaxPage(page: Page): Promise<number> {
  try {
    if (DEBUG) {
      const paginationSnapshot = await page
        .evaluate(() => {
          const nav = document.querySelector(".usa-pagination");
          const links = Array.from(
            document.querySelectorAll(".usa-pagination a"),
          ).map((a) => ({
            text: (a.textContent || "").trim(),
            href: a.getAttribute("href") || "",
            ariaLabel: a.getAttribute("aria-label") || "",
            className: a.className || "",
          }));
          return {
            url: window.location.href,
            hasPagination: !!nav,
            linkCount: links.length,
            links,
          };
        })
        .catch(() => null);

      if (paginationSnapshot) {
        debugLog(
          `Pagination snapshot: url=${paginationSnapshot.url}, hasPagination=${paginationSnapshot.hasPagination}, linkCount=${paginationSnapshot.linkCount}`,
        );
        paginationSnapshot.links.forEach((link, idx) => {
          debugLog(
            `Pagination link[${idx}] text="${link.text}" aria="${link.ariaLabel}" href="${link.href}" class="${link.className}"`,
          );
        });
      } else {
        debugLog("Failed to collect pagination snapshot from page context.");
      }
    }

    // Primary source of truth: the explicit "Last page" pagination anchor.
    // Example:
    // <a href="?page=62" class="usa-pagination__link usa-pagination__next-page" aria-label="Last page">
    const lastPageHref = await page
      .$eval(
        '.usa-pagination a.usa-pagination__link.usa-pagination__next-page[aria-label="Last page"]',
        (el: any) => el?.getAttribute?.("href"),
      )
      .catch(() => null);
    debugLog(
      `Primary selector .usa-pagination a.usa-pagination__link.usa-pagination__next-page[aria-label="Last page"] => ${lastPageHref ?? "null"}`,
    );

    if (lastPageHref) {
      const query = lastPageHref.includes("?")
        ? lastPageHref.split("?")[1]
        : lastPageHref;
      const pageParam = new URLSearchParams(query).get("page");
      const pageIndex = pageParam !== null ? parseInt(pageParam, 10) : NaN;

      if (Number.isInteger(pageIndex) && pageIndex >= 0) {
        debugLog(
          `Returning total pages from explicit Last page href "${lastPageHref}": ${pageIndex + 1}`,
        );
        return pageIndex + 1;
      }
      debugLog(
        `Explicit Last page href present but page param could not be parsed: "${lastPageHref}"`,
      );
    }

    // Fallback selectors for unexpected markup variations.
    let lastPageLink = await page
      .$eval('a[aria-label="Last page"]', (el: any) =>
        el?.getAttribute?.("href"),
      )
      .catch(() => null);
    debugLog(
      `Fallback selector a[aria-label="Last page"] => ${lastPageLink ?? "null"}`,
    );

    if (!lastPageLink) {
      lastPageLink = await page
        .$eval("a.usa-pagination__next-page", (el: any) =>
          el?.getAttribute?.("href"),
        )
        .catch(() => null);
      debugLog(
        `Fallback selector a.usa-pagination__next-page => ${lastPageLink ?? "null"}`,
      );
    }

    if (!lastPageLink) {
      // Fallback: find all pagination links and get the highest page number
      const allPages = await page
        .$$eval('a[href*="page="]', (links: any) => {
          const pageNums = links
            .map((link: any) => {
              const match = link.getAttribute("href")?.match(/page=(\d+)/);
              return match ? parseInt(match[1]) : null;
            })
            .filter((num: any): num is number => num !== null);
          return Math.max(...pageNums, 0);
        })
        .catch(() => 0);
      debugLog(`Max page index from all hrefs with page= => ${allPages}`);

      if (allPages > 0) {
        debugLog(`Returning total pages from fallback links: ${allPages + 1}`);
        return allPages + 1;
      }
    }

    // Parse the last page link if found
    if (lastPageLink) {
      const pageNum = lastPageLink.match(/page=(\d+)/);
      if (pageNum) {
        debugLog(
          `Returning total pages from lastPageLink "${lastPageLink}": ${parseInt(pageNum[1]) + 1}`,
        );
        return parseInt(pageNum[1]) + 1;
      }
      debugLog(
        `Could not parse page number from lastPageLink "${lastPageLink}"`,
      );
    }

    debugLog("No pagination match found. Returning total pages: 1");
    return 1;
  } catch {
    debugLog("Error in getMaxPage(). Returning total pages: 1");
    return 1;
  }
}

async function scrapePageItems(page: Page): Promise<FileItem[]> {
  const items = await page.$$eval(".item-list ul li", (elements: any) => {
    return elements.map((el: any) => {
      const link = el.querySelector("a");
      if (!link) return null;
      const href = link.getAttribute("href") || "";
      const text = (link.textContent || "").trim();
      const absoluteUrl = href
        ? new URL(href, window.location.origin).toString()
        : "";
      return { href: absoluteUrl, text };
    });
  });

  return items
    .filter(
      (item: any): item is { href: string; text: string } => item !== null,
    )
    .map((item: any) => ({
      id: extractIdFromItem(item.text, item.href),
      filename: item.text,
      url: item.href,
      dataset: null, // will be set later
      sourceKey: "", // will be set later
      sourceLabel: "", // will be set later
      page: 0, // will be set later
      timestamp: "", // will be set when the page is scraped
    }));
}

async function scrapePage(
  pool: PagePool,
  target: ScrapeTarget,
  pageNum: number,
  retries: number = 3,
): Promise<{ items: FileItem[]; detectedTotalPages: number }> {
  const page = await pool.acquire();

  try {
    const url = buildPaginatedUrl(target.listingBaseUrl, pageNum);

    try {
      await page.goto(url, { waitUntil: "domcontentloaded", timeout: 30000 });
      await page
        .waitForSelector(".item-list ul li", { timeout: 10000 })
        .catch(async () => {
          console.warn(
            `⚠️  Pagination not found for ${target.label}, trying to dismiss CAPTCHA...`,
          );

          // Try to click the "I am not a robot" button
          const buttonClicked = await page.evaluate(() => {
            // @ts-ignore - document is available in page context
            const button = document.querySelector(
              'input[type="button"][value="I am not a robot"]',
            ) as HTMLInputElement;
            if (button) {
              console.log("  🤖 Found CAPTCHA button, clicking...");
              button.click();
              return true;
            }
            return false;
          });

          if (buttonClicked) {
            console.log(
              `  ⏳ Clicked CAPTCHA button, waiting 3s for reload...`,
            );
            // Wait for CAPTCHA to be dismissed and page to reload
            await new Promise((resolve) => setTimeout(resolve, 3000));
          }
        });
    } catch (error) {
      if (retries > 0) {
        console.warn(
          `⚠️  Retrying page ${pageNum} of ${target.label} (${retries} retries left)`,
        );
        pool.release(page);
        await new Promise((resolve) =>
          setTimeout(resolve, 1000 * (4 - retries)),
        );
        return scrapePage(pool, target, pageNum, retries - 1);
      }
      throw error;
    }

    const items = await scrapePageItems(page);
    const detectedTotalPages = await getMaxPage(page);
    const detectedAt = new Date().toISOString();
    items.forEach((item) => {
      item.dataset = target.legacyDatasetNumber ?? null;
      item.sourceKey = target.key;
      item.sourceLabel = target.label;
      item.page = pageNum;
      item.timestamp = detectedAt;
    });
    return { items, detectedTotalPages };
  } catch (error) {
    console.error(
      `❌ Error scraping page ${pageNum} of ${target.label}:`,
      error,
    );
    return { items: [], detectedTotalPages: 1 };
  } finally {
    pool.release(page);
  }
}

async function scrapeTarget(
  pool: PagePool,
  target: ScrapeTarget,
): Promise<TargetInfo> {
  const page = await pool.acquire();
  const datasetInfo: TargetInfo = {
    key: target.key,
    label: target.label,
    listingBaseUrl: target.listingBaseUrl,
    legacyDatasetNumber: target.legacyDatasetNumber,
    totalPages: 0,
    files: [],
  };

  try {
    const baseUrl = target.listingBaseUrl;
    console.log(`\n📊 Scraping ${target.label}...`);
    debugLog(`${target.label} initial URL: ${baseUrl}`);

    // Load canonical dataset URL (without explicit ?page=0) for page-count detection.
    await page.goto(baseUrl, { waitUntil: "domcontentloaded", timeout: 30000 });
    debugLog(`${target.label} landed URL: ${page.url()}`);

    await page
      .waitForSelector(".usa-pagination", { timeout: 10000 })
      .catch(async () => {
        console.warn(
          `⚠️  Pagination not found for ${target.label}, trying to dismiss CAPTCHA...`,
        );

        // Try to click the "I am not a robot" button
        const buttonClicked = await page.evaluate(() => {
          // @ts-ignore - document is available in page context
          const button = document.querySelector(
            'input[type="button"][value="I am not a robot"]',
          ) as HTMLInputElement;
          if (button) {
            console.log("  🤖 Found CAPTCHA button, clicking...");
            button.click();
            return true;
          }
          return false;
        });

        if (buttonClicked) {
          console.log(`  ⏳ Clicked CAPTCHA button, waiting 3s for reload...`);
          // Wait for CAPTCHA to be dismissed and page to reload
          await new Promise((resolve) => setTimeout(resolve, 3000));
          debugLog(`${target.label} URL after CAPTCHA click: ${page.url()}`);
        } else {
          debugLog(
            `${target.label} CAPTCHA button not found when pagination missing.`,
          );
        }
      });

    // Ensure we are on the canonical dataset URL for pagination parsing.
    if (page.url() !== baseUrl) {
      debugLog(
        `${target.label} normalizing to canonical URL for pagination detection: ${baseUrl}`,
      );
      await page.goto(baseUrl, {
        waitUntil: "domcontentloaded",
        timeout: 30000,
      });
      debugLog(`${target.label} canonical landed URL: ${page.url()}`);
    }

    // Get total pages
    datasetInfo.totalPages = await getMaxPage(page);
    console.log(`📄 Total pages: ${datasetInfo.totalPages}`);
    pool.release(page);

    // Dynamically set concurrency based on dataset size
    let concurrencyLimit = 1;
    if (datasetInfo.totalPages > 100) {
      concurrencyLimit = 14;
      console.log(
        `⚡ Large dataset detected, increasing concurrency to ${concurrencyLimit}`,
      );
    } else if (datasetInfo.totalPages > 50) {
      concurrencyLimit = 4;
    }

    let nextPageToQueue = 0;
    while (nextPageToQueue < datasetInfo.totalPages) {
      const batchStart = nextPageToQueue;
      const batchEndExclusive = Math.min(
        batchStart + concurrencyLimit,
        datasetInfo.totalPages,
      );

      const batch: Promise<{
        items: FileItem[];
        detectedTotalPages: number;
      }>[] = [];
      for (
        let pageIndex = batchStart;
        pageIndex < batchEndExclusive;
        pageIndex++
      ) {
        batch.push(scrapePage(pool, target, pageIndex));
      }

      const results = await Promise.all(batch);

      for (let resultIndex = 0; resultIndex < results.length; resultIndex++) {
        const { items, detectedTotalPages } = results[resultIndex];

        if (detectedTotalPages > datasetInfo.totalPages) {
          console.log(
            `📈 ${target.label} expanded from ${datasetInfo.totalPages} to ${detectedTotalPages} pages (detected while scraping)`,
          );
          datasetInfo.totalPages = detectedTotalPages;
        }

        datasetInfo.files.push(...items);
        if (items.length > 0) {
          const pageNum = batchStart + resultIndex + 1;
          console.log(
            `✅ Page ${pageNum}: ${items.length} files (Total: ${datasetInfo.files.length})`,
          );
        }
      }

      nextPageToQueue = batchEndExclusive;

      // Small delay between batches to be respectful to server
      if (nextPageToQueue < datasetInfo.totalPages) {
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
    }

    console.log(
      `🎉 ${target.label}: ${datasetInfo.files.length} files total`,
    );
  } catch (error) {
    console.error(`❌ Error scraping ${target.label}:`, error);
  }

  return datasetInfo;
}

async function main() {
  const runLogger = new RunLogger();
  runLogger.start();
  let cleanupResources: (() => Promise<void>) | null = null;
  try {
    const runtimeConfig = parseRuntimeConfig(process.argv);
    const cliTargetInputs = parseCliTargetInputs(process.argv);
    const fileTargetInputs = runtimeConfig.targetUrlListPath
      ? await loadTargetUrlInputsFromFile(runtimeConfig.targetUrlListPath)
      : [];
    const combinedCliTargetInputs = [...cliTargetInputs, ...fileTargetInputs];
    const cliTargets = buildTargetsFromCliInputs(combinedCliTargetInputs);
    const cliOnly = process.argv.includes("--only-cli-targets");
    const configuredTargets = cliOnly
      ? cliTargets
      : [...SCRAPE_TARGETS, ...cliTargets];
    const uniqueTargets = new Map<string, ScrapeTarget>();
    for (const target of configuredTargets) {
      uniqueTargets.set(target.key, target);
    }
    const activeTargets = Array.from(uniqueTargets.values());
    if (activeTargets.length === 0) {
      throw new Error(
        "No scrape targets configured. Add defaults or provide --target-url.",
      );
    }

    if (fileTargetInputs.length > 0) {
      console.log(
        `📄 Loaded ${fileTargetInputs.length} target URL(s) from ${path.resolve(
          runtimeConfig.targetUrlListPath!,
        )}.`,
      );
    }

    if (cliTargets.length > 0) {
      console.log(
        `🧩 Loaded ${cliTargets.length} CLI target(s)${cliOnly ? " (only-cli-targets mode)" : ""}.`,
      );
      for (const target of cliTargets) {
        console.log(`   - ${target.key}: ${target.listingBaseUrl}`);
      }
    }

    let wsEndpoints: string[] = [];
    if (runtimeConfig.wsWorkerListPath) {
      wsEndpoints = await loadWsEndpointsFromFile(runtimeConfig.wsWorkerListPath);
      console.log(
        `🔌 Loaded ${wsEndpoints.length} WS endpoint(s) from ${path.resolve(
          runtimeConfig.wsWorkerListPath,
        )}`,
      );
    }

    // Check for existing session
    const existingSession = await loadSessionIfExists();
    let session: SessionState;
    let allDatasets: TargetInfo[] = [];
    let completedDatasets: string[] = [];

    if (existingSession) {
      const normalizedCompletedTargetKeys = Array.isArray(
        (existingSession as any).completedTargetKeys,
      )
        ? ((existingSession as any).completedTargetKeys as string[])
        : Array.isArray((existingSession as any).completedDatasets)
          ? ((existingSession as any).completedDatasets as number[]).map(
              (num) => `dataset_${num}`,
            )
          : [];
      const normalizedAllTargets = Array.isArray((existingSession as any).allTargets)
        ? ((existingSession as any).allTargets as TargetInfo[])
        : Array.isArray((existingSession as any).allDatasets)
          ? ((existingSession as any).allDatasets as any[]).map((dataset) => ({
              key: `dataset_${dataset.dataset}`,
              label: `Dataset ${dataset.dataset}`,
              listingBaseUrl: `https://www.justice.gov/epstein/doj-disclosures/data-set-${dataset.dataset}-files`,
              legacyDatasetNumber: dataset.dataset,
              totalPages: dataset.totalPages,
              files: dataset.files,
            }))
          : [];

      const answer = await question(
        `\n📋 Found pending session from ${existingSession.startTime}\n` +
          `   Completed targets: ${normalizedCompletedTargetKeys.join(", ") || "none"}\n` +
          `   Resume? (y/n): `,
      );

      if (answer === "y" || answer === "yes") {
        console.log("✅ Resuming previous session...");
        session = {
          startTime: existingSession.startTime,
          completedTargetKeys: normalizedCompletedTargetKeys,
          allTargets: normalizedAllTargets,
        };
        allDatasets = normalizedAllTargets;
        completedDatasets = normalizedCompletedTargetKeys;
      } else {
        console.log("🗑️  Starting fresh...");
        await deleteSessionFile();
        session = {
          startTime: new Date().toISOString(),
          completedTargetKeys: [],
          allTargets: [],
        };
      }
    } else {
      session = {
        startTime: new Date().toISOString(),
        completedTargetKeys: [],
        allTargets: [],
      };
    }

    let localBrowser: Browser | null = null;
    const wsBrowserByEndpoint = new Map<string, Promise<Browser>>();
    const wsContexts: BrowserContext[] = [];

    async function closeBrowserResources(): Promise<void> {
      await Promise.all(wsContexts.map((ctx) => ctx.close().catch(() => undefined)));
      wsContexts.length = 0;

      for (const browserPromise of wsBrowserByEndpoint.values()) {
        const browser = await browserPromise.catch(() => null);
        await browser?.close().catch(() => undefined);
      }
      wsBrowserByEndpoint.clear();

      if (localBrowser) {
        await localBrowser.close().catch(() => undefined);
        localBrowser = null;
      }
    }
    cleanupResources = closeBrowserResources;

    async function createWorkerPage(
      workerIndex: number,
    ): Promise<{ page: Page; close: () => Promise<void> }> {
      const userAgent = USER_AGENTS[randomInt(0, USER_AGENTS.length - 1)];
      if (wsEndpoints.length > 0) {
        const endpoint = wsEndpoints[workerIndex % wsEndpoints.length];
        let browserPromise = wsBrowserByEndpoint.get(endpoint);
        if (!browserPromise) {
          browserPromise = firefox.connect(endpoint, { timeout: 240000 });
          wsBrowserByEndpoint.set(endpoint, browserPromise);
        }
        const browser = await browserPromise;
        const context = await browser.newContext({
          userAgent,
          viewport: {
            width: randomInt(1366, 1920),
            height: randomInt(768, 1080),
          },
        });
        await context
          .setExtraHTTPHeaders({
            "accept-language": "en-US,en;q=0.9",
          })
          .catch(() => undefined);
        wsContexts.push(context);
        const page = await context.newPage();
        page.setDefaultTimeout(45000);
        console.log(
          `Worker ${workerIndex + 1} connecting via WS endpoint ${
            endpoint
          } and running startup flow...`,
        );
        for (let attempt = 0; attempt < 3; attempt++) {
          if (await runEpsteinStartupProcedure(page, workerIndex + 1)) break;
          await sleep(2000);
        }
        return {
          page,
          close: async () => {
            await context.close().catch(() => undefined);
          },
        };
      }

      if (!localBrowser) {
        localBrowser = await chromium.launch({
          headless: false,
          executablePath:
            process.env.CHROME_PATH ||
            "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe",
        });
      }
      const context = await localBrowser.newContext({
        userAgent,
        viewport: {
          width: randomInt(1366, 1920),
          height: randomInt(768, 1080),
        },
      });
      await context
        .setExtraHTTPHeaders({
          "accept-language": "en-US,en;q=0.9",
        })
        .catch(() => undefined);
      const page = await context.newPage();
      page.setDefaultTimeout(45000);
      console.log(
        `Worker ${workerIndex + 1} launched local browser and running startup flow...`,
      );
      for (let attempt = 0; attempt < 3; attempt++) {
        if (await runEpsteinStartupProcedure(page, workerIndex + 1)) break;
        await sleep(2000);
      }
      return {
        page,
        close: async () => {
          await context.close().catch(() => undefined);
        },
      };
    }

    // Create a page pool with dynamic sizing based on expected concurrency
    const pool = new PagePool(runtimeConfig.workerCount, createWorkerPage);
    await pool.initialize();

    const pendingTargets = activeTargets.filter(
      (target) => !completedDatasets.includes(target.key),
    );

    if (pendingTargets.length > 0) {
      console.log(
        `\n📊 Scraping ${pendingTargets.length} remaining targets...`,
      );

      // Scrape one target at a time for stability.
      for (const target of pendingTargets) {
        const datasetInfo = await scrapeTarget(pool, target);
        allDatasets.push(datasetInfo);
        completedDatasets.push(target.key);

        // Save progress after each target.
        session.completedTargetKeys = completedDatasets;
        session.allTargets = allDatasets;
        await saveSession(session);
      }
    } else {
      console.log("✅ All targets already completed!");
    }

    await pool.cleanup();
    await closeBrowserResources();
    cleanupResources = null;

    // Save results: produce a summary JSON and separate JSON files for each dataset
    const isoTimestamp = new Date().toISOString();
    const safeTimestamp = isoTimestamp.replace(/[:.]/g, "-");

    // Create output directory
    const outputDir = "scraped_data";
    await fs.mkdir(outputDir, { recursive: true });

    // Summary file
    const summary = allDatasets.map((dataset) => ({
      timestamp: isoTimestamp,
      targetKey: dataset.key,
      targetLabel: dataset.label,
      dataset: dataset.legacyDatasetNumber ?? null,
      totalPages: dataset.totalPages,
      fileCount: dataset.files.length,
    }));

    const summaryFilename = path.join(
      outputDir,
      `summary_${safeTimestamp}.json`,
    );
    await fs.writeFile(summaryFilename, JSON.stringify(summary, null, 2));

    // Save each target's files separately to ensure isolation.
    for (const dataset of allDatasets) {
      const filenameSuffix = dataset.legacyDatasetNumber ?? dataset.key;
      const datasetFilename = path.join(
        outputDir,
        `dataset_${filenameSuffix}_${safeTimestamp}.json`,
      );
      await fs.writeFile(
        datasetFilename,
        JSON.stringify(dataset.files, null, 2),
      );
    }

    const totalFiles = allDatasets.reduce(
      (sum, ds) => sum + ds.files.length,
      0,
    );

    console.log("\n" + "=".repeat(60));
    console.log("✅ Scraping complete!");
    console.log("📊 Summary:");
    for (const ds of allDatasets) {
      const label = ds.legacyDatasetNumber
        ? `Dataset ${ds.legacyDatasetNumber}`
        : ds.label;
      console.log(
        `   ${label}: ${ds.totalPages} pages, ${ds.files.length} files`,
      );
    }
    console.log(`📁 Total files: ${totalFiles}`);
    console.log(`💾 Output saved to: ${outputDir}/`);

    const runLogPath = await runLogger.flushToFile(outputDir, isoTimestamp);
    console.log(`📝 Run log saved to: ${runLogPath}`);

    // Clean up session file on successful completion
    await deleteSessionFile();
  } catch (error) {
    console.error("❌ Error:", error);
    try {
      const fallbackIsoTimestamp = new Date().toISOString();
      const fallbackLogPath = await runLogger.flushToFile(
        "scraped_data",
        fallbackIsoTimestamp,
      );
      console.error(`📝 Run log saved to: ${fallbackLogPath}`);
    } catch (logError) {
      console.error("❌ Failed to save run log:", logError);
    }
    process.exit(1);
  } finally {
    if (cleanupResources) {
      await cleanupResources().catch(() => undefined);
    }
    runLogger.stop();
  }
}

main().catch(console.error);
