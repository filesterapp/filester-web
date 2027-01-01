// SPDX-License-Identifier: AGPL-3.0-only

// Two real Chromium pages send each other files through a real server:
//   cd test && npm install && npx playwright install chromium && npm test
// Checks every received byte, and that none of them passed the server.

import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import { execFileSync, spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { createReadStream } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const { chromium } = createRequire(import.meta.url)("playwright");

const ROOT = fileURLToPath(new URL("..", import.meta.url));
const PORT = 18000 + (process.pid % 2000);
const HOST = `http://localhost:${PORT}`;
const MB = 1024 * 1024;

const work = await mkdtemp(join(tmpdir(), "filester-web-"));
const binary = join(work, "server");
execFileSync("go", ["build", "-o", binary, "."], { cwd: ROOT, stdio: "inherit" });

const sha = async (path) => {
  const hash = createHash("sha256");
  for await (const chunk of createReadStream(path)) hash.update(chunk);
  return hash.digest("hex");
};

async function makeFile(name, size) {
  const path = join(work, name);
  const bytes = randomBytes(size);
  await writeFile(path, bytes);
  return { name, input: path, sha: createHash("sha256").update(bytes).digest("hex") };
}

const server = spawn(binary, { env: { ...process.env, ADDR: `localhost:${PORT}` }, stdio: "inherit" });
const stepPages = new AsyncLocalStorage();
let browser;
let failed = false;

/** A page of its own browser profile, counting what it exchanges with the server. */
async function openPage(hash = "", clockMinutes = 0) {
  const context = await browser.newContext({ acceptDownloads: true });
  await context.addInitScript((offset) => {
    const now = Date.now;
    Date.now = () => now() + offset;
  }, clockMinutes * 60_000);
  // Reaches the page's connections, to cut one in the middle.
  await context.addInitScript(() => {
    const Real = globalThis.RTCPeerConnection;
    globalThis.testConnections = [];
    globalThis.RTCPeerConnection = class extends Real {
      constructor(...args) {
        super(...args);
        globalThis.testConnections.push(this);
        this.addEventListener("connectionstatechange", () => console.log(`connection ${this.connectionState}`));
        this.addEventListener("iceconnectionstatechange", () => console.log(`ice ${this.iceConnectionState}`));
      }
    };
  });
  const page = await context.newPage();
  stepPages.getStore()?.push(page);
  page.log = [];
  const started = Date.now();
  page.on("console", (message) => page.log.push(`${Date.now() - started} ms: ${message.text()}`));
  page.serverBytes = 0;
  page.received = [];
  page.on("websocket", (socket) => {
    socket.on("framesent", ({ payload }) => { page.serverBytes += payload.length; });
    socket.on("framereceived", ({ payload }) => { page.serverBytes += payload.length; });
  });
  page.on("request", (request) => { page.serverBytes += request.postDataBuffer()?.length ?? 0; });
  page.on("pageerror", (error) => { page.failure = error; });
  page.on("download", (download) => page.received.push(download));
  page.setDefaultTimeout(20_000);
  await page.goto(`${HOST}/${hash}`);
  await page.waitForFunction(() => /^[A-Z]{2}-\d{4}$/.test(document.getElementById("code").textContent));
  await page.waitForFunction(() => document.getElementById("state").textContent.startsWith("Ready"));
  page.code = await page.textContent("#code");
  return page;
}

/** Waits until the newest transfer has ended, and checks how. */
async function lastStatus(page, pattern, timeout = 90_000) {
  const ended = await page.waitForFunction(() => {
    const text = document.querySelector("#transfers li .quiet, #transfers li .problem")?.textContent ?? "";
    return /^(Done|Failed)/.test(text) && text;
  }, null, { timeout });
  assert.match(await ended.jsonValue(), new RegExp(pattern));
}

async function send(from, to, files) {
  await from.fill("#to", to.code.toLowerCase().replace("-", ""));
  await from.setInputFiles("#files", files.map((file) => file.input));
  await from.click("#send button[type=submit]");
}

async function checkReceived(page, files) {
  for (let i = 0; i < 100 && page.received.length < files.length; i++) await new Promise((r) => setTimeout(r, 100));
  const got = new Map();
  for (const download of page.received) got.set(download.suggestedFilename(), await sha(await download.path()));
  assert.deepEqual(got, new Map(files.map((file) => [file.name, file.sha])));
  page.received.length = 0;
}

/** What every page of a failed step showed. */
async function report(pages) {
  for (const page of pages) {
    console.error(`  ${page.code}: ${await page.textContent("main ul#transfers").catch(() => "closed")}`);
    for (const line of page.log) console.error(`    ${line}`);
  }
}

const steps = {
  async "several files arrive whole, and not through the server"() {
    const [a, b] = [await openPage(), await openPage()];
    const files = [await makeFile("small.txt", 11), await makeFile("empty.bin", 0), await makeFile("big.bin", 40 * MB + 17)];
    await send(a, b, files);
    await b.waitForSelector(`#offers li:has-text("${a.code} wants to send you 3 files")`);
    await b.click("#offers button.primary");
    await Promise.all([lastStatus(a, "^Done"), lastStatus(b, "^Done")]);
    await checkReceived(b, files);
    const through = a.serverBytes + b.serverBytes;
    assert.ok(through < 200_000, `${through} bytes went to or came from the server`);
    console.log(`  40 MB sent, ${through} bytes of signaling`);
  },

  async "a cut connection goes on where it stopped"() {
    const [a, b] = [await openPage(), await openPage()];
    const files = [await makeFile("long.bin", 300 * MB)];
    await send(a, b, files);
    await b.click("#offers button.primary");
    await b.waitForFunction(() => { const v = document.querySelector("#transfers progress")?.value; return v > 0.05 && v < 0.9; }, null, { polling: 5 });
    await a.evaluate(() => {
      globalThis.sawReconnect = false;
      new MutationObserver(() => {
        if (document.querySelector("#transfers").textContent.includes("Reconnecting")) globalThis.sawReconnect = true;
      }).observe(document.querySelector("#transfers"), { subtree: true, childList: true, characterData: true });
    });
    await b.evaluate(() => globalThis.testConnections.at(-1).close());
    await Promise.all([lastStatus(a, "^Done"), lastStatus(b, "^Done")]);
    assert.ok(await a.evaluate(() => globalThis.sawReconnect), "the connection was not cut in the middle");
    await checkReceived(b, files);
  },

  async "a name outside ASCII stays as it is"() {
    const [a, b] = [await openPage(), await openPage()];
    const name = "çalışma 日本 (1).txt";
    const buffer = randomBytes(5 * MB);
    await send(a, b, [{ input: { name, mimeType: "text/plain", buffer } }]);
    await b.click("#offers button.primary");
    await lastStatus(b, "^Done");
    await checkReceived(b, [{ name, sha: createHash("sha256").update(buffer).digest("hex") }]);
  },

  async "a text is shown, not downloaded"() {
    const b = await openPage();
    const a = await openPage(`#${b.code}`);
    assert.equal(await a.inputValue("#to"), b.code);
    await a.fill("#text", "<b>hello</b>\nsecond line");
    await a.click("#send button[type=submit]");
    await b.click("#offers button.primary");
    await lastStatus(b, "^Done");
    assert.equal(await b.textContent("#transfers pre"), "<b>hello</b>\nsecond line");
    assert.equal(b.received.length, 0);
  },

  async "clocks that are an hour off do no harm"() {
    const [a, b] = [await openPage("", 60), await openPage("", -60)];
    const files = [await makeFile("clock.bin", 3 * MB)];
    await send(a, b, files);
    // Longer than the wait for a new code when the old one looks expired.
    await new Promise((r) => setTimeout(r, 12_000));
    assert.equal(await b.textContent("#code"), b.code);
    assert.equal(await a.textContent("#code"), a.code);
    await b.click("#offers button.primary");
    await Promise.all([lastStatus(a, "^Done"), lastStatus(b, "^Done")]);
    await checkReceived(b, files);
  },

  async "declining and a wrong code end at once"() {
    const [a, b] = [await openPage(), await openPage()];
    const files = [await makeFile("no.txt", 5)];
    await send(a, b, files);
    await b.click("#offers button:not(.primary)");
    await lastStatus(a, "^Failed: declined by recipient", 5000);
    // The chance that the changed code is in use is one in millions.
    await send(a, { code: `${b.code.slice(0, 3)}${String((Number(b.code.slice(3)) + 1) % 10000).padStart(4, "0")}` }, files);
    await lastStatus(a, "^Failed: no open page has this code", 5000);
  },
};

try {
  for (let i = 0; ; i++) {
    if (await fetch(`${HOST}/healthz`).then((r) => r.ok, () => false)) break;
    if (i > 50) throw new Error("the server did not start");
    await new Promise((r) => setTimeout(r, 100));
  }
  // Without a UTF-8 locale Chromium on Linux saves such names as "download".
  browser = await chromium.launch({ env: { ...process.env, LC_ALL: "C.UTF-8" } });
  // Each has pages of its own, so they run side by side.
  await Promise.all(Object.entries(steps).map(async ([name, step]) => {
    const pages = [];
    try {
      await stepPages.run(pages, step);
      for (const page of pages) {
        if (page.failure) throw page.failure;
        await page.context().close();
      }
      console.log(`ok   ${name}`);
    } catch (error) {
      failed = true;
      console.error(`FAIL ${name}\n`, error);
      await report(pages);
    }
  }));
} finally {
  await browser?.close();
  server.kill();
  await rm(work, { recursive: true, force: true });
}
process.exit(failed ? 1 : 0);
