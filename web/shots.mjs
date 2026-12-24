// Fixed views of a map build, for round-by-round comparison.
// node shots.mjs <outdir> [views.json] [url]
import { chromium } from "playwright-core";
import fs from "node:fs";
const [out, viewsFile = "views/idx12.json", url = "http://127.0.0.1:5188/?data=island-chen-idx12"] = process.argv.slice(2);
const views = JSON.parse(fs.readFileSync(viewsFile));
fs.mkdirSync(out, { recursive: true });
const browser = await chromium.launch({ executablePath: process.env.CHROMIUM || "/usr/bin/google-chrome", args: ["--no-sandbox", "--use-angle=gl-egl", "--ignore-gpu-blocklist"] });
const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
page.on("pageerror", (e) => console.log("[pageerror]", e.message));
let t = Date.now();
await page.goto(url);
await page.waitForFunction(() => window.__setView && document.querySelector("canvas"), null, { timeout: 90000 });
await page.waitForTimeout(3000);
console.log("load", Date.now() - t, "ms", await page.evaluate(() => { const g = document.createElement("canvas").getContext("webgl2"); const e = g?.getExtension("WEBGL_debug_renderer_info"); return e ? g.getParameter(e.UNMASKED_RENDERER_WEBGL) : "?"; }));
for (const v of views) {
  t = Date.now();
  await page.evaluate((v) => window.__setView(v.target, v.zoom), v);
  await page.waitForTimeout(v.wait ?? 2500);
  await page.screenshot({ path: `${out}/${v.name}.png` });
  console.log(v.name, Date.now() - t, "ms");
}
await browser.close();
