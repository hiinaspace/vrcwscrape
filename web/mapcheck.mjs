// Drives search, a pick, the overlay and a click on a building. node mapcheck.mjs <outdir> [url]
import fs from "node:fs";
import { chromium } from "playwright-core";
const [out, url = "http://127.0.0.1:5188/map.html"] = process.argv.slice(2);
fs.mkdirSync(out, { recursive: true });
const browser = await chromium.launch({ channel: "chrome", args: ["--use-gl=angle", "--ignore-gpu-blocklist"] });
const fails = [];
const check = (name, ok, note = "") => { console.log(ok ? "ok  " : "FAIL", name, note); if (!ok) fails.push(name); };
const idle = (page) => page.evaluate(() => new Promise((r) => { const m = window.__map; m.loaded() && !m.isMoving() ? r() : m.once("idle", r); }));
for (const [kind, viewport] of [["desktop", { width: 1440, height: 900 }], ["phone", { width: 390, height: 844 }]]) {
  const page = await browser.newPage({ viewport });
  page.on("pageerror", (e) => check("no page error", false, e.message));
  let bytes = 0;
  page.on("response", async (r) => { if (/names|parts|near/.test(r.url())) bytes += (await r.body().catch(() => "")).length; });
  await page.goto(url);
  await page.waitForFunction(() => window.__map?.loaded(), null, { timeout: 15000 });
  await idle(page);
  await page.screenshot({ path: `${out}/${kind}-1-open.png` });
  await page.fill("#search input", "japan shrine");
  await page.waitForSelector("#hits button", { timeout: 15000 });
  const first = await page.textContent("#hits button");
  check(`${kind} search finds the world`, /japan shrine/i.test(first), first);
  await page.screenshot({ path: `${out}/${kind}-2-search.png` });
  await page.click("#hits button");
  await page.waitForSelector(".maplibregl-popup li", { timeout: 15000 });
  await page.waitForTimeout(400);
  await idle(page);
  const near = await page.$$eval(".maplibregl-popup li", (l) => l.map((x) => x.textContent));
  check(`${kind} lists 12 similar worlds`, near.length === 12, near.slice(0, 4).join(" | "));
  await page.screenshot({ path: `${out}/${kind}-3-picked.png` });
  await page.click(".maplibregl-popup .all");
  await page.waitForTimeout(300);
  await idle(page);
  await page.screenshot({ path: `${out}/${kind}-4-near.png` });
  // click a building and make sure the card names the world whose building it is
  await page.click(".maplibregl-popup-close-button");
  const want = await page.evaluate(async () => {
    const m = window.__map; m.jumpTo({ zoom: 17.5 }); await new Promise((r) => m.once("idle", r));
    // aim well inside a building: its middle and 3 px either side must all be the same world
    const mid = (f) => { const c = f.geometry.coordinates[0]; const p = m.project([(c[0][0] + c[2][0]) / 2, (c[0][1] + c[2][1]) / 2]); return [-3, 0, 3].map((d) => [p.x + d, p.y + d]); };
    const h = m.queryRenderedFeatures({ layers: ["homes"] }).find((f) => { const p = m.project(f.geometry.coordinates[0][0]); return p.x > 60 && p.x < innerWidth - 60 && p.y > 300 && p.y < innerHeight - 100 && mid(f).every((q) => m.queryRenderedFeatures(q, { layers: ["world-names", "homes"] })[0]?.properties.r === f.properties.r); });
    const c = h.geometry.coordinates[0]; const p = m.project([(c[0][0] + c[2][0]) / 2, (c[0][1] + c[2][1]) / 2]);
    const top = m.queryRenderedFeatures(p, { layers: ["world-names", "homes"] })[0];
    const r = top.properties.r;
    const dir = new URL(".", new URL(new URLSearchParams(location.search).get("tiles") ?? "/citymap/map.pmtiles", location.href));
    const d = await (await fetch(new URL(`parts/${Math.floor(r / 200)}.json`, dir))).json();
    return { x: p.x, y: p.y, n: d.n[r % 200], id: d.id[r % 200] };
  });
  await page.mouse.click(want.x, want.y);
  await page.waitForSelector(".maplibregl-popup b");
  const got = await page.textContent(".maplibregl-popup b");
  const href = await page.getAttribute(".maplibregl-popup a", "href");
  check(`${kind} building opens its own world`, got === want.n && href.endsWith(want.id), got);
  console.log(`     ${kind} data downloaded, map tiles aside: ${(bytes / 1e6).toFixed(2)} MB uncompressed`);
  await page.close();
}
await browser.close();
process.exit(fails.length ? 1 : 0);
