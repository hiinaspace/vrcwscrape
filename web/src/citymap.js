import * as maplibregl from "maplibre-gl";
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url";
import "maplibre-gl/dist/maplibre-gl.css";
import { Protocol } from "pmtiles";
import "./citymap.css";

maplibregl.setWorkerUrl(workerUrl);
maplibregl.addProtocol("pmtiles", new Protocol().tile);
const DATA = new URLSearchParams(location.search).get("tiles") ?? "/citymap/map.pmtiles";
const source = "city";
// Road width in real metres from zoom 15 up; below that, wide enough to read.
const metres = (m, low) => [
  "interpolate", ["exponential", 2], ["zoom"],
  ...low.flat(), 15, Math.max(m / 2.39, low.at(-1)[1]), 20, (m / 2.39) * 32,
];
const ROADS = [
  ["tertiary", "#d5d1c8", "#ffffff", 12, [[10, 0.5], [12, 1.4]]],
  ["secondary", "#cfcabd", "#ffffff", 16, [[9, 0.7], [12, 2.2]]],
  ["primary", "#dcb96a", "#fce9ae", 20, [[7, 0.9], [12, 3.2]]],
  ["motorway", "#c98a2e", "#f8bd5a", 30, [[6, 1.2], [12, 4.6]]],
];
const wider = (e) => e.map((v, i) => (i > 3 && i % 2 === 0 ? v + 1.4 : v));
const fill = (id, color, extra = {}) => ({ id, type: "fill", source, "source-layer": id, paint: { "fill-color": color, ...extra } });
const road = (cls, part, color, width) => ({
  id: `${cls}-${part}`, type: "line", source, "source-layer": "roads",
  filter: ["==", ["get", "class"], cls],
  layout: { "line-cap": "round", "line-join": "round", "line-sort-key": 1 },
  paint: { "line-color": color, "line-width": width },
});
/** A world's name, and how many more share its building from `least` worlds up. */
const named = (least) => ["case", [">=", ["coalesce", ["get", "w"], 1], least],
  ["format", ["get", "n"], {}, "\n", {}, ["concat", "+", ["to-string", ["-", ["get", "w"], 1]], " more"], { "font-scale": 0.8, "text-color": "#7a5c36" }],
  ["format", ["get", "n"], {}]];
/** A place's name, with its name in the local language below. */
const local = ["case", ["has", "l"],
  ["format", ["get", "n"], {}, "\n", {}, ["get", "l"], { "font-scale": 0.75 }],
  ["format", ["get", "n"], {}]];
const text = (id, layer, layout, paint = {}, more = {}) => ({
  id, type: "symbol", source, "source-layer": layer,
  layout: { "text-font": ["Noto Sans"], "text-field": ["get", "n"], "text-padding": 6, "symbol-sort-key": ["get", "k"], ...layout },
  paint: { "text-color": "#3c3c3c", "text-halo-color": "#ffffff", "text-halo-width": 1.5, ...paint },
  ...more,
});

const linked = location.hash !== ""; // the map writes its own position there at once
const map = new maplibregl.Map({
  container: "map",
  hash: true,
  bounds: [[-0.2, -0.2], [0.2, 0.2]],
  minZoom: 8,
  maxZoom: 19,
  attributionControl: { compact: true, customAttribution: "World data: VRChat public listings" },
  localIdeographFontFamily: '"Noto Sans CJK JP", "Hiragino Sans", "Yu Gothic", sans-serif',
  style: {
    version: 8,
    sources: { [source]: { type: "vector", url: `pmtiles://${new URL(DATA, location.href)}` } },
    layers: [
      { id: "water", type: "background", paint: { "background-color": "#a9d3de" } },
      fill("land", "#f3f1ea", { "fill-outline-color": "#8fbecb" }),
      fill("urban", "#e9e6df"),
      fill("core", "#dedad2"),
      fill("parks", "#cbe6c3"),
      fill("homes", ["interpolate", ["linear"], ["coalesce", ["get", "w"], 1], 1, "#cfcac0", 2, "#bdb5a8", 10, "#9a8f80", 40, "#7d7264"], { "fill-outline-color": "#b9b3a7" }),
      { id: "streets-case", type: "line", source, "source-layer": "streets", minzoom: 13, paint: { "line-color": "#d3cec3", "line-width": wider(metres(8, [[12, 0.3], [13, 0.8]])) } },
      { id: "streets", type: "line", source, "source-layer": "streets", layout: { "line-cap": "round" }, paint: { "line-color": "#ffffff", "line-width": metres(8, [[12, 0.3], [13, 0.8]]) } },
      ...ROADS.map(([c, line, , m, low]) => road(c, "case", line, wider(metres(m, low)))),
      ...ROADS.map(([c, , face, m, low]) => road(c, "face", face, metres(m, low))),
      text("world-names", "worlds", { "text-field": ["step", ["zoom"], named(5), 17.5, named(2)], "text-size": ["interpolate", ["linear"], ["zoom"], 12, 10.5, 17, 14], "text-max-width": 9 }, {}, { minzoom: 12.5, filter: ["<=", ["get", "f"], ["zoom"]] }),
      text("hood-names", "places", {
        "text-field": local, "text-size": ["interpolate", ["linear"], ["zoom"], 12.5, 12, 16, 16],
        "text-letter-spacing": 0.06, "text-max-width": 8, "text-padding": 14,
      }, { "text-color": "#5b6b86", "text-halo-width": 2 }, { minzoom: 12.6, maxzoom: 16.6, filter: ["==", ["get", "t"], "hood"] }),
      text("place-names", "places", {
        "text-field": ["step", ["zoom"], ["get", "n"], 10.5, local],
        "text-size": ["interpolate", ["linear"], ["zoom"], 8, ["case", ["<", ["get", "k"], 10], 14, 11], 13, ["case", ["<", ["get", "k"], 10], 24, 19]],
        "text-letter-spacing": 0.02,
      }, { "text-color": "#2f2f2f", "text-halo-width": 2 }, { maxzoom: 14.5, filter: ["==", ["get", "t"], "town"] }),
    ],
  },
});
map.addControl(new maplibregl.NavigationControl({ showCompass: false }), "bottom-right");
map.dragRotate.disable();
map.touchZoomRotate.disableRotation();
if (!linked) {
  const fit = ({ sourceId, sourceDataType }) => {
    if (sourceId !== source || sourceDataType !== "metadata") return;
    map.off("sourcedata", fit);
    const { bounds } = map.getSource(source); // the tile file knows its own extent
    if (bounds) map.fitBounds(bounds, { padding: 20, animate: false });
  };
  map.on("sourcedata", fit);
}
window.__map = map; // for the screenshot tool

const base = new URL(".", new URL(DATA, location.href));
const get = (file, init) => fetch(new URL(file, base), init);
let loading;
/** Every world's name, fetched when the search box is first used. */
const names = () => (loading ??= get("names.json").then((r) => r.json())
  .then((w) => ({ ...w, find: w.n.map((n) => n.normalize("NFKC").toLowerCase()) })));
const PART = 200; // rows per file, as in citymap_search_data.py
const parts = new Map();
/** What a card shows about one world; its part of the list is fetched once. */
async function world(row) {
  const k = Math.floor(row / PART), i = row % PART;
  if (!parts.has(k)) parts.set(k, get(`parts/${k}.json`).then((r) => r.json()).catch((e) => { parts.delete(k); throw e; }));
  const p = await parts.get(k);
  return { row, id: p.id[i], n: p.n[i], a: p.a[i], v: p.v[i], at: p.at[i] };
}
const K = 12;
async function nearest(row) {
  const from = row * K * 4;
  const r = await get("near.u32", { headers: { Range: `bytes=${from}-${from + K * 4 - 1}` } });
  const bytes = await r.arrayBuffer();
  return [...new Uint32Array(r.status === 206 ? bytes : bytes.slice(from, from + K * 4))];
}

const line = (parent, tag, value) => Object.assign(parent.appendChild(document.createElement(tag)), { textContent: value });
const empty = { type: "FeatureCollection", features: [] };
const point = (at, properties) => ({ type: "Feature", properties, geometry: { type: "Point", coordinates: at } });
map.on("load", () => {
  map.addSource("picked", { type: "geojson", data: empty });
  map.addLayer({ id: "near-dots", type: "circle", source: "picked", paint: {
    "circle-radius": ["case", ["get", "self"], 8, 6], "circle-color": ["case", ["get", "self"], "#c5221f", "#1a73e8"],
    "circle-stroke-color": "#ffffff", "circle-stroke-width": 2 } });
  map.addLayer({ id: "near-names", type: "symbol", source: "picked", filter: ["!", ["get", "self"]],
    layout: { "text-font": ["Noto Sans"], "text-field": ["get", "n"], "text-size": 13, "text-anchor": "top", "text-offset": [0, 0.7], "text-max-width": 10 },
    paint: { "text-color": "#174ea6", "text-halo-color": "#ffffff", "text-halo-width": 2 } });
});

const card = new maplibregl.Popup({ maxWidth: "300px", offset: 10 });
card.on("close", () => map.getSource("picked")?.setData(empty));
let picks = 0;
async function pick(row, fly, all) {
  const turn = ++picks;
  const others = (all ?? []).filter((r) => r !== row).slice(0, 60);
  const [me, near, here] = await Promise.all([world(row), nearest(row).then((l) => Promise.all(l.map(world))), Promise.all(others.map(world))]);
  if (turn !== picks) return; // a later pick won
  const box = document.createElement("div");
  line(box, "b", me.n);
  line(box, "small", `by ${me.a}, ${me.v.toLocaleString()} visits`);
  Object.assign(line(box, "a", "Open in VRChat"), { href: `https://vrchat.com/home/world/${me.id}`, target: "_blank", rel: "noreferrer" });
  if (here.length) {
    line(box, "h2", `Also in this building (${all.length - 1})`);
    const l = box.appendChild(document.createElement("ol"));
    for (const w of here) line(l.appendChild(document.createElement("li")), "button", w.n).onclick = () => pick(w.row, false, all);
  }
  line(box, "h2", "Most similar worlds");
  const list = box.appendChild(document.createElement("ol"));
  for (const w of near) line(list.appendChild(document.createElement("li")), "button", w.n).onclick = () => pick(w.row, true);
  Object.assign(line(box, "button", "Show them all on the map"), { className: "all" }).onclick = () => {
    const b = new maplibregl.LngLatBounds();
    for (const w of [me, ...near]) b.extend(w.at);
    map.fitBounds(b, { padding: 90, maxZoom: 16 });
  };
  card.setLngLat(me.at).setDOMContent(box).addTo(map);
  map.getSource("picked").setData({ type: "FeatureCollection", features: [
    ...near.map((w) => point(w.at, { r: w.row, n: w.n, self: false })), point(me.at, { r: row, n: me.n, self: true }) ] });
  if (fly) map.flyTo({ center: me.at, zoom: Math.max(map.getZoom(), 16), offset: [0, 120] });
}
window.__pick = pick; // for the screenshot tool

const clickable = ["near-dots", "near-names", "world-names", "homes"];
map.on("click", (e) => {
  const { x, y } = e.point;
  const near = matchMedia("(pointer: coarse)").matches ? 12 : 4; // forgive a near miss
  const hit = map.queryRenderedFeatures(e.point, { layers: clickable })[0]
    ?? map.queryRenderedFeatures([[x - near, y - near], [x + near, y + near]], { layers: clickable })[0];
  if (!hit) return;
  // a name stands for its building, which knows everyone inside
  const home = map.queryRenderedFeatures({ layers: ["homes"] }).find((f) => f.properties.r === hit.properties.r && f.properties.all);
  pick(hit.properties.r, false, home && JSON.parse(home.properties.all));
});
for (const layer of clickable) {
  map.on("mouseenter", layer, () => (map.getCanvas().style.cursor = "pointer"));
  map.on("mouseleave", layer, () => (map.getCanvas().style.cursor = ""));
}

const form = document.querySelector("#search");
const input = form.querySelector("input");
const hits = document.querySelector("#hits");
async function search() {
  const q = input.value.normalize("NFKC").toLowerCase().trim();
  if (!q) return hits.replaceChildren();
  const w = await names();
  if (q !== input.value.normalize("NFKC").toLowerCase().trim()) return; // typed on since
  const found = [];
  w.find.forEach((n, r) => { if (n.includes(q)) found.push(r); });
  // p is ten times the log of visits: an exact name first, a matching start counts tenfold
  const score = (r) => w.p[r] + (w.find[r] === q ? 1e3 : w.find[r].startsWith(q) ? 10 : 0);
  found.sort((a, b) => score(b) - score(a));
  const top = await Promise.all(found.slice(0, 8).map(world));
  if (q !== input.value.normalize("NFKC").toLowerCase().trim()) return;
  hits.replaceChildren(...top.map(({ row: r, n, a }) => {
    const li = document.createElement("li");
    const b = line(li, "button", n);
    b.type = "button";
    line(b, "small", ` by ${a}`);
    b.onclick = () => { hits.replaceChildren(); input.blur(); pick(r, true); };
    return li;
  }));
  if (!found.length) line(hits, "li", "No world has that name").className = "none";
}
input.addEventListener("focus", names, { once: true });
input.addEventListener("input", search);
form.addEventListener("submit", async (e) => { e.preventDefault(); await search(); hits.querySelector("button")?.click(); });
