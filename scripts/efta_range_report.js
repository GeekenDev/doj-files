#!/usr/bin/env node

import fs from 'node:fs';
import path from 'node:path';

const targetDir = process.argv[2] ? path.resolve(process.argv[2]) : path.resolve('new');
const eftaPattern = /EFTA(\d+)/g;

function collectEftaNumbers(value, out) {
  if (typeof value === 'string') {
    let match;
    while ((match = eftaPattern.exec(value)) !== null) {
      out.push(Number.parseInt(match[1], 10));
    }
    eftaPattern.lastIndex = 0;
    return;
  }

  if (Array.isArray(value)) {
    for (const item of value) collectEftaNumbers(item, out);
    return;
  }

  if (value && typeof value === 'object') {
    for (const key of Object.keys(value)) {
      collectEftaNumbers(value[key], out);
    }
  }
}

function formatEftaNumber(n) {
  return `EFTA${String(n).padStart(8, '0')}`;
}

function main() {
  if (!fs.existsSync(targetDir)) {
    console.error(`Directory not found: ${targetDir}`);
    process.exit(1);
  }

  const files = fs
    .readdirSync(targetDir, { withFileTypes: true })
    .filter((d) => d.isFile() && d.name.toLowerCase().endsWith('.json'))
    .map((d) => d.name)
    .sort((a, b) => a.localeCompare(b));

  if (files.length === 0) {
    console.log(`No .json files found in ${targetDir}`);
    return;
  }

  const global = [];
  let filesWithMatches = 0;

  for (const name of files) {
    const fullPath = path.join(targetDir, name);
    const raw = fs.readFileSync(fullPath, 'utf8');

    let parsed;
    try {
      parsed = JSON.parse(raw);
    } catch (err) {
      console.log(`${name}: invalid JSON (${err.message})`);
      continue;
    }

    const found = [];
    collectEftaNumbers(parsed, found);

    if (found.length === 0) {
      console.log(`${name}: no EFTA numbers found`);
      continue;
    }

    filesWithMatches += 1;
    global.push(...found);

    const min = Math.min(...found);
    const max = Math.max(...found);
    console.log(`${name}: min=${formatEftaNumber(min)} max=${formatEftaNumber(max)} count=${found.length}`);
  }

  if (global.length === 0) {
    console.log('\nNo EFTA numbers found in any JSON file.');
    return;
  }

  const globalMin = Math.min(...global);
  const globalMax = Math.max(...global);

  console.log('\nOverall:');
  console.log(`files_scanned=${files.length}`);
  console.log(`files_with_efta=${filesWithMatches}`);
  console.log(`min=${formatEftaNumber(globalMin)}`);
  console.log(`max=${formatEftaNumber(globalMax)}`);
  console.log(`total_matches=${global.length}`);
}

main();
