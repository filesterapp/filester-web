// SPDX-License-Identifier: AGPL-3.0-only

// Takes the pictures in docs/images from the running page:
//   cd test && npm install && npx playwright install chromium && npm run screenshots
// A desktop window sends to a phone-sized one; both are put on one picture.

import { execFileSync, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const { chromium } = createRequire(import.meta.url)("playwright");

const ROOT = fileURLToPath(new URL("..", import.meta.url));
const PORT = 20000 + (process.pid % 2000);
const HOST = `http://localhost:${PORT}`;
const MB = 1024 * 1024;

const work = await mkdtemp(join(tmpdir(), "filester-web-"));
execFileSync("go", ["build", "-o", join(work, "server"), "."], { cwd: ROOT, stdio: "inherit" });
const server = spawn(join(work, "server"), { env: { ...process.env, ADDR: `localhost:${PORT}` }, stdio: "inherit" });
let browser;

async function makeFile(name, size) {
  await writeFile(join(work, name), randomBytes(size));
  return join(work, name);
}

async function openPage(viewport) {
  const context = await browser.newContext({ viewport, deviceScaleFactor: 2 });
  const page = await context.newPage();
  page.setDefaultTimeout(20_000);
  await page.goto(HOST);
  await page.waitForFunction(() => document.getElementById("state").textContent.startsWith("Ready"));
  return page;
}

async function picture(name, sender, receiver) {
  // The pointer would light up what it happens to be over.
  await Promise.all([sender.mouse.move(0, 0), receiver.mouse.move(0, 0)]);
  const [left, right] = await Promise.all([sender.screenshot(), receiver.screenshot()]);
  const context = await browser.newContext({ viewport: { width: 1340, height: 800 }, deviceScaleFactor: 1.5 });
  const page = await context.newPage();
  const source = (shot) => `data:image/png;base64,${shot.toString("base64")}`;
  await page.setContent(`<style>
    body { margin: 0; height: 800px; display: flex; gap: 40px; align-items: center; justify-content: center; background: #dfe5ee }
    img { display: block; border: 1px solid #aeb8c6; box-shadow: 0 12px 32px #0003 }
  </style>
  <img src="${source(left)}" style="width: 850px; border-radius: 10px">
  <img src="${source(right)}" style="width: 350px; border-radius: 26px">`);
  await page.screenshot({ path: join(ROOT, "docs/images", name) });
  await context.close();
}

try {
  browser = await chromium.launch({ env: { ...process.env, LC_ALL: "C.UTF-8" } });
  const desktop = { width: 960, height: 760 };
  const phone = { width: 390, height: 800 };
  const [sender, receiver] = await Promise.all([openPage(desktop), openPage(phone)]);
  const send = async () => {
    await sender.fill("#to", await receiver.textContent("#code"));
    await sender.click("#send button[type=submit]");
    await receiver.waitForSelector("#offers .primary");
  };
  const done = (page) => page.waitForFunction(() => document.querySelector("#transfers .quiet")?.textContent === "Done");

  // Photos are chosen, and the other side is asked.
  await sender.setInputFiles("#files", await Promise.all([1, 2, 3].map((n) => makeFile(`beach-${n}.jpg`, n * 2 * MB))));
  await send();
  await sender.evaluate(() => { document.activeElement.blur(); scrollTo(0, document.body.scrollHeight); });
  await picture("request.png", sender, receiver);
  await receiver.click("#offers .primary");
  await Promise.all([done(sender), done(receiver)]);

  // A link, shown on the other side. Fresh pages, so that the row is in view.
  const [sender2, receiver2] = await Promise.all([openPage(desktop), openPage(phone)]);
  await sender2.fill("#to", await receiver2.textContent("#code"));
  await sender2.fill("#text", "https://example.com/recipes/lemon-cake");
  await sender2.click("#send button[type=submit]");
  await receiver2.click("#offers .primary");
  await Promise.all([done(sender2), done(receiver2)]);
  for (const page of [sender2, receiver2]) await page.evaluate(() => scrollTo(0, document.body.scrollHeight));
  await picture("link.png", sender2, receiver2);

  // A large file under way.
  const [sender3, receiver3] = await Promise.all([openPage(desktop), openPage(phone)]);
  await sender3.setInputFiles("#files", await makeFile("holiday-film.mp4", 700 * MB));
  await sender3.fill("#to", await receiver3.textContent("#code"));
  await sender3.click("#send button[type=submit]");
  await receiver3.click("#offers .primary");
  for (const page of [sender3, receiver3]) await page.evaluate(() => scrollTo(0, document.body.scrollHeight));
  await receiver3.waitForFunction(() => document.querySelector("#transfers progress").value > 0.35);
  await picture("transfer.png", sender3, receiver3);
} finally {
  await browser?.close();
  server.kill();
  await rm(work, { recursive: true, force: true });
}
