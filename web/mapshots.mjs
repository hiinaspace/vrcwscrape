// Fixed views of the map page. Usage: node mapshots.mjs <outdir> [url] [views.json]
import fs from "node:fs";
import { chromium } from "playwright-core";
const [out, url = "http://127.0.0.1:5188/map.html", file = "views/citymap.json"] = process.argv.slice(2);
fs.mkdirSync(out, { recursive: true });
const browser = await chromium.launch({ channel: "chrome", args: ["--use-gl=angle", "--ignore-gpu-blocklist"] });
const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
page.on("console", (m) => ["error", "warning"].includes(m.type()) && console.log(m.type(), m.text().slice(0, 300)));
page.on("pageerror", (e) => console.log("pageerror", e.message));
await page.goto(url);
await page.waitForFunction(() => window.__map?.loaded(), null, { timeout: 12000 });
for (const [name, lng, lat, zoom] of JSON.parse(fs.readFileSync(file))) {
  const ms = await page.evaluate(([c, z]) => new Promise((done) => {
    const t = performance.now();
    window.__map.once("idle", () => done(Math.round(performance.now() - t)));
    window.__map.jumpTo({ center: c, zoom: z });
  }), [[lng, lat], zoom]);
  await page.screenshot({ path: `${out}/${name}.png` });
  console.log(name, zoom, `${ms} ms`);
}
await browser.close();
