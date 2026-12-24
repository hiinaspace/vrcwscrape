// Drives the map view: switch, search, pick, similar, building, sidebar, back. node test/map/check.mjs <base> <outdir>
import { chromium } from "playwright";
import fs from "node:fs";
const [base = "http://127.0.0.1:5190/", out = "test/.out/map"] = process.argv.slice(2);
fs.mkdirSync(out, { recursive: true });
const browser = await chromium.launch({ channel: process.env.CHANNEL ?? "chrome", args: ["--use-gl=angle", "--ignore-gpu-blocklist"] });
let bad = 0;
const check = (name, ok, note = "") => { console.log(ok ? "ok  " : "FAIL", name, note); if (!ok) bad++; };
for (const [kind, viewport] of [["desktop", { width: 1440, height: 900 }], ["phone", { width: 390, height: 844 }]]) {
  const page = await browser.newPage({ viewport, hasTouch: kind === "phone" });
  page.on("pageerror", (e) => check(`${kind} page error`, false, e.message));
  page.on("console", (m) => { if (/error|warning/.test(m.type())) console.log("    console:", m.text().slice(0, 200)); });
  const still = () => page.evaluate(() => new Promise((r) => { const m = window.__map; m.loaded() && !m.isMoving() ? r() : m.once("idle", () => r()); }));
  const shot = async (n) => { await still(); await page.waitForTimeout(350); await page.screenshot({ path: `${out}/${kind}-${n}.png` }); };
  let mapFiles = 0;
  page.on("request", (r) => { if (/citymap|map\/city|at\.bin|maplibre/.test(r.url())) mapFiles++; });
  await page.goto(base);
  await page.evaluate(() => window.vrcwSearchReady);
  check(`${kind} list view loads no map code`, mapFiles === 0, `${mapFiles} requests`);
  await page.screenshot({ path: `${out}/${kind}-0-list.png` });
  await page.click("[data-testid=view-map]");
  await page.waitForFunction(() => window.__map?.loaded(), null, { timeout: 30000 });
  await shot("1-map");
  await page.fill("#q", "shrine");
  await page.waitForFunction(() => /[1-9]/.test(document.querySelector("#summary").textContent) && window.__map.querySourceFeatures("found").length > 0);
  await shot("2-search");
  const id = await page.evaluate(async () => (await window.vrcwSearch.query({ q: "japan shrine", sort: "relevance", limit: 1 })).ids[0]);
  await page.fill("#q", "japan shrine");
  await page.waitForFunction((x) => document.querySelector("#results li")?.dataset.id === x, id);
  if (kind === "desktop") await page.click("#results li .title");
  else await page.evaluate(() => document.querySelector("#results li .title").click());
  await page.waitForSelector("[data-testid=similar-list] li[data-id]");
  await page.waitForTimeout(300);
  await shot("3-picked");
  const dots = await page.evaluate(() => window.__map.getSource("picked")._data?.geojson?.features?.length ?? window.__map.querySourceFeatures("picked").length);
  check(`${kind} picked world and its similar worlds are marked`, dots >= 2, `${dots}`);
  // a click on a building opens the world that building belongs to
  const spot = await page.evaluate(async () => {
    const m = window.__map; m.jumpTo({ zoom: 17.6 }); await new Promise((r) => m.once("idle", r));
    const c = m.getContainer();
    for (const f of m.queryRenderedFeatures({ layers: ["homes"] })) {
      const xs = f.geometry.coordinates[0].map((p) => m.project(p)), n = xs.length - 1;
      const x = xs.slice(0, n).reduce((s, p) => s + p.x, 0) / n, y = xs.slice(0, n).reduce((s, p) => s + p.y, 0) / n;
      if (x < 40 || y < 40 || x > c.clientWidth - 60 || y > c.clientHeight * 0.45) continue;
      if (m.queryRenderedFeatures([x, y]).some((g) => g.source !== "city" || g.layer.type === "symbol")) continue;
      const b = c.getBoundingClientRect(); return { x: x + b.x, y: y + b.y, r: f.properties.r };
    }
  });
  const was = await page.getAttribute("[data-testid=world-card]", "data-id");
  await page.mouse.click(spot.x, spot.y);
  await page.waitForFunction((x) => { const c = document.querySelector("[data-testid=world-card]"); return c && c.dataset.id !== x; }, was);
  const got = await page.getAttribute("[data-testid=world-card]", "data-id");
  const pos = await page.evaluate(() => window.__map.getSource("picked")._data?.geojson?.features?.at(-1)?.properties.r);
  check(`${kind} a building opens its own world`, pos === undefined || pos === spot.r, `${got}`);
  await shot("4-building");
  const url = page.url();
  await page.goBack(); await page.waitForTimeout(500);
  check(`${kind} Back returns to the world before`, (await page.getAttribute("[data-testid=world-card]", "data-id")) === was);
  await page.goto("about:blank"); await page.goto(url);
  await page.waitForFunction(() => window.__map?.loaded(), null, { timeout: 30000 });
  await page.waitForSelector("[data-testid=similar-list] li[data-id]");
  check(`${kind} the address reopens the same world on the map`, (await page.getAttribute("[data-testid=world-card]", "data-id")) === got);
  await page.click(".dhead .back");
  if (kind === "desktop") {
    await page.click("#side-tabs [data-side=filters]"); await shot("5-filters");
    await page.click("[data-testid=side-toggle]"); await shot("6-closed");
    const w = await page.evaluate(() => [document.querySelector("#map").clientWidth, window.__map.getCanvas().clientWidth, innerWidth]);
    check("desktop closed sidebar gives the map the full width", w[0] === w[2] && w[1] === w[2], w.join(" "));
    await page.click("[data-testid=side-toggle]");
  }
  await page.click("[data-testid=view-list]");
  await page.waitForTimeout(300);
  check(`${kind} back to the list`, await page.isVisible("#results li") && !(await page.isVisible("#map")) && !/view=map|#/.test(page.url()), page.url());
  if (kind === "desktop") { await page.click("[data-testid=side-toggle]"); await page.waitForTimeout(200); await page.screenshot({ path: `${out}/desktop-7-list-closed.png` }); }
  await page.close();
}
await browser.close();
process.exit(bad ? 1 : 0);
