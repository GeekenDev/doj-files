import axios from "axios";
import { createWriteStream } from "fs";
import * as fs from "fs/promises";
import * as path from "path";

const WORKERS = Number.parseInt(process.env.EFTA_WORKERS ?? "10", 10);
const EFTA_LIST_FILE = path.resolve(
  process.env.EFTA_LIST_FILE ?? "opt/VOL00009_efta_filenames.txt",
);
const FORWARD_API_URL =
  process.env.FORWARD_API_URL ?? "http://localhost:8080/api/forward";
const FORWARD_API_KEY = process.env.FORWARD_API_KEY ?? "my-auth-key-1";
const LOG_FILE = path.resolve(
  process.env.EFTA_LOG_FILE ?? "scraped_data/hosting_check/efta_range_scan.log",
);

const PRAGMA_HEADER =
  "akamai-x-cache-on, akamai-x-cache-remote-on, akamai-x-check-cacheable, akamai-x-get-cache-key, akamai-x-get-extracted-values, akamai-x-get-nonces, akamai-x-get-ssl-client-session-id, akamai-x-get-true-cache-key, akamai-x-serial-no";
const ACCEPT_HEADER = "application/pdf";
const COOKIE_HEADER =
  "_ga=GA1.1.362349105.1771549226; nmstat=8f38d342-59d1-09e8-87cf-7b85259db154; ak_bmsc=27E0B50E066CCEA03DF4EF6E1877F083~000000000000000000000000000000~YAAQalUXAgcFJW6cAQAA22UOiB6BF/S/0sUUAfRscbsMbBuERki9c9RLkeGEXaqc61th8er+c1RFxWhnDdkjDnusJrgO/SkYp2nQHIyqyRWTEB3i3e1BSf7VLM8/yHz/XK+pNLMsKP35qDdEYYhG3FzS1cNhGJxF60/13LbIkmagTp9PzGiutidepg33tchkc2xh1fTk7BLjcaF0+3FtY4i2Si/9IKSjCJdGurmwBxBos2Saq0eQqdvNS5vPy+A48wSuhkAICgEDT6vbmhGeTLY30lczsIxohO+qAe8wZbVbzTUUnkiKDvYlwQEWo+JOJBRmS1H4lbmUELbdTmY1IFimCwZNxzf1s4eAR6umyig35edxiHZPtGj6hUNVe7tWlgm0VAAM+s6iRAHcxsG+k6zbe9dHgN0zHzGqF4/plsGppQ5Jx59hK5d0xgIGanXAqno+5E9TFRRwP8MhjkTP2WpkblTNP5f+bwT0mjY3NTbSTEw67zJaKTqcy3ERFH0=; _ga_CSLL4ZEK4L=GS2.1.s1771806552$o29$g1$t1771809698$j32$l0$h0; justiceGovAgeVerified=true";

function extractStatus(data) {
  const candidates = [
    data?.responseStatus,
    data?.statusCode,
    data?.status,
    data?.response?.status,
    data?.response?.statusCode,
    data?.result?.status,
    data?.result?.statusCode,
  ];
  for (const value of candidates) {
    const parsed = Number.parseInt(String(value), 10);
    if (Number.isInteger(parsed)) return parsed;
  }
  return null;
}

function extractHeaders(data) {
  return (
    data?.responseHeaders ??
    data?.headers ??
    data?.response?.headers ??
    data?.result?.headers ??
    {}
  );
}

function headerValue(headers, key) {
  if (!headers || typeof headers !== "object") return "";
  const target = key.toLowerCase();
  for (const [k, v] of Object.entries(headers)) {
    if (String(k).toLowerCase() === target) {
      return Array.isArray(v) ? String(v[0] ?? "") : String(v ?? "");
    }
  }
  return "";
}

function extractBodyBuffer(data) {
  const nodes = [data, data?.response, data?.result];
  for (const node of nodes) {
    if (!node || typeof node !== "object") continue;
    const bodyBase64 =
      typeof node.responseBodyBase64 === "string"
        ? node.responseBodyBase64
        : typeof node.bodyBase64 === "string"
          ? node.bodyBase64
          : null;
    if (bodyBase64) {
      return Buffer.from(bodyBase64, "base64");
    }

    if (Buffer.isBuffer(node.body)) {
      return node.body;
    }
    if (Array.isArray(node.body)) {
      return Buffer.from(node.body);
    }
    if (typeof node.body === "string") {
      const dataUriMatch = node.body.match(/^data:.*?;base64,(.*)$/i);
      if (dataUriMatch) {
        return Buffer.from(dataUriMatch[1], "base64");
      }
      const isBase64 = Boolean(
        node.bodyIsBase64 || node.isBase64 || node.base64Encoded,
      );
      if (isBase64) {
        return Buffer.from(node.body, "base64");
      }
      if (node.body.length > 0) {
        // If replacement chars are present, bytes are lossy and cannot be hashed correctly.
        if (node.body.includes("\uFFFD")) {
          return null;
        }
        return Buffer.from(node.body, "binary");
      }
    }
  }
  return null;
}

function classifyResponse(status, contentType) {
  if (status === 200) {
    return contentType.includes("application/pdf")
      ? "200 ok-pdf"
      : contentType
        ? `200 ok-${contentType}`
        : "200 ok-unknown-content-type";
  }
  if (status === 404) return "404 not-found";
  if (status === 403) return "403 forbidden";
  if (status === 429) return "429 rate-limited";
  if (status === 503) return "503 service-unavailable";
  return `${status} status-${status}`;
}

async function sha256HexLikeTesting2(buffer) {
  const hashBuffer = await crypto.subtle.digest("SHA-256", buffer);
  const hashView = new DataView(hashBuffer);
  let hashHex = "";
  for (let i = 0; i < hashView.byteLength; i++) {
    hashHex += hashView.getUint8(i).toString(16).padStart(2, "0");
  }
  return hashHex;
}

async function fallbackFetchPdfBytes(url) {
  const response = await axios.get(url, {
    responseType: "arraybuffer",
    timeout: 60000,
    headers: {
      Pragma: PRAGMA_HEADER,
      Accept: ACCEPT_HEADER,
      Cookie: COOKIE_HEADER,
      "User-Agent":
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.0.0 Safari/537.36",
    },
    validateStatus: () => true,
    maxBodyLength: Infinity,
    maxContentLength: Infinity,
  });

  const contentType = String(
    response.headers?.["content-type"] || "",
  ).toLowerCase();
  if (response.status !== 200 || !contentType.includes("application/pdf")) {
    return null;
  }
  const data = response.data;
  if (!data) return null;
  return Buffer.isBuffer(data) ? data : Buffer.from(data);
}

async function writeLine(stream, line) {
  if (stream.write(line)) return;
  await new Promise((resolve) => stream.once("drain", resolve));
}

async function loadCompletedEftaNumbers(logPath) {
  const completed = new Set();
  try {
    const raw = await fs.readFile(logPath, "utf8");
    const lines = raw.split(/\r?\n/);
    for (const line of lines) {
      const match = line.match(/^(EFTA\d{8}),\s/);
      if (!match) continue;
      completed.add(match[1]);
    }
  } catch (error) {
    if (error?.code !== "ENOENT") {
      throw error;
    }
  }
  return completed;
}

async function loadTargetEftaNumbers() {
  await fs.access(EFTA_LIST_FILE);
  const raw = await fs.readFile(EFTA_LIST_FILE, "utf8");
  const targets = [];
  const seen = new Set();
  for (const line of raw.split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    const match = trimmed.match(/(EFTA\d{8})/i);
    if (!match) continue;
    const efta = match[1].toUpperCase();
    if (seen.has(efta)) continue;
    seen.add(efta);
    targets.push(efta);
  }
  if (targets.length === 0) {
    throw new Error(`No valid EFTA ids found in list file: ${EFTA_LIST_FILE}`);
  }
  return { targets, source: `list:${EFTA_LIST_FILE}` };
}

async function scanRange() {
  if (!Number.isInteger(WORKERS) || WORKERS < 1) {
    throw new Error(`Invalid worker count: workers=${WORKERS}`);
  }

  const { targets, source } = await loadTargetEftaNumbers();
  await fs.mkdir(path.dirname(LOG_FILE), { recursive: true });
  const completed = await loadCompletedEftaNumbers(LOG_FILE);
  const pending = [];
  for (const eftaNumber of targets) {
    if (!completed.has(eftaNumber)) {
      pending.push(eftaNumber);
    }
  }

  const logExists = await fs
    .access(LOG_FILE)
    .then(() => true)
    .catch(() => false);
  const logStream = createWriteStream(LOG_FILE, {
    flags: "a",
    encoding: "utf8",
  });
  if (!logExists) {
    await writeLine(
      logStream,
      "EFTA_NUMBER  RESPONSE_STATUS  SHA256 of the PDF if response is 200.\n",
    );
  }

  let processed = 0;
  const total = pending.length;
  let nextIndex = 0;
  let logWriteChain = Promise.resolve();

  function appendLogLine(line) {
    logWriteChain = logWriteChain.then(() => writeLine(logStream, line));
    return logWriteChain;
  }

  async function processOneNumber(eftaNumber) {
    const requestUrl = `https://akamai-staging.justice.gov/epstein/files/DataSet%209/${eftaNumber}.pdf`;

    let responseStatus = "error";
    let sha256 = "";

    try {
      const response = await axios.post(
        FORWARD_API_URL,
        {
          tlsClientIdentifier: "chrome_105",
          requestUrl,
          requestMethod: "GET",
          sessionId: "my-custom-sessionid",
          isByteResponse: true,
          headers: {
            Pragma: PRAGMA_HEADER,
            Accept: ACCEPT_HEADER,
            Cookie: COOKIE_HEADER,
          },
          // connectTo: {
          //   "akamai-staging.justice.gov:443": "23.1.104.241:443",
          // },
        },
        {
          headers: {
            "x-api-key": FORWARD_API_KEY,
          },
          timeout: 60000,
          maxBodyLength: Infinity,
          maxContentLength: Infinity,
          validateStatus: () => true,
        },
      );

      const data = response.data;
      const status = extractStatus(data);
      const headers = extractHeaders(data);
      const contentType = headerValue(headers, "content-type").toLowerCase();

      if (status === null) {
        responseStatus = `forward-http-${response.status}`;
      } else {
        responseStatus = classifyResponse(status, contentType);
        if (status === 200 && contentType.includes("application/pdf")) {
          let bodyBuffer = extractBodyBuffer(data);
          if (!bodyBuffer || bodyBuffer.length === 0) {
            bodyBuffer = await fallbackFetchPdfBytes(requestUrl);
          }
          if (bodyBuffer && bodyBuffer.length > 0) {
            sha256 = await sha256HexLikeTesting2(bodyBuffer);
          }
        }
      }
    } catch (error) {
      responseStatus = `error:${
        error instanceof Error
          ? error.message.replace(/\s+/g, " ")
          : String(error)
      }`;
    }

    await appendLogLine(`${eftaNumber}, ${responseStatus}, ${sha256}\n`);
    processed += 1;
    if (processed % 100 === 0 || processed === total) {
      console.log(`Progress: ${processed}/${total}`);
    }
  }

  async function workerLoop() {
    while (true) {
      const currentIndex = nextIndex;
      if (currentIndex >= pending.length) return;
      nextIndex += 1;
      await processOneNumber(pending[currentIndex]);
    }
  }

  try {
    const targetTotal = targets.length;
    const resumedCount = targetTotal - pending.length;
    console.log(
      `Starting scan with ${WORKERS} workers (source=${source}, targets=${targetTotal}, already_logged=${resumedCount}, remaining=${pending.length})`,
    );
    if (pending.length === 0) {
      console.log(`Nothing to do. Range already complete in ${LOG_FILE}`);
      return;
    }
    await Promise.all(Array.from({ length: WORKERS }, () => workerLoop()));
    await logWriteChain;
  } finally {
    await new Promise((resolve) => logStream.end(resolve));
  }

  console.log(`Done. Wrote ${total} new rows to ${LOG_FILE}`);
}

scanRange().catch((error) => {
  console.error("Fatal error:", error);
  process.exit(1);
});
