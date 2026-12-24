// The city map of all worlds: MapLibre over one PMTiles file. Loaded only when the map view is first opened.
// Worlds are numbered by search index (`idx`), so everything else about them comes from the engine.
import * as maplibregl from "maplibre-gl";
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url";
import "maplibre-gl/dist/maplibre-gl.css";
import { PMTiles, Protocol, type RangeResponse, type Source } from "pmtiles";
import { MapIndex, base } from "./mapindex";

export interface Named { idx: number; name: string }
export interface CityMap {
  /** dots for the worlds a search found, best first; names for the first few */
  found(idx: number[], named: Named[]): void;
  /** mark one world and the ones most like it; null clears */
  select(me: Named | null, similar: Named[]): void;
  /** move to a world unless it is already comfortably in view */
  show(idx: number): void;
  frame(idx: number[]): void;
  /** worlds in the same building, the most visited first */
  building(idx: number): number[];
  /** go to a position written by `moved` */
  go(hash: string): void;
  resize(): void;
}

const V = "city";
// ---- style. Road widths are real metres from zoom 15 up; below that, wide enough to read.
const metres = (m: number, low: number[][]): any[] => [
  "interpolate", ["exponential", 2], ["zoom"], ...low.flat(), 15, Math.max(m / 2.39, low.at(-1)![1]), 20, (m / 2.39) * 32,
];
const wider = (e: any[]) => e.map((v, i) => (i > 3 && i % 2 === 0 ? v + 1.4 : v));
const ROADS: [string, string, string, number, number[][]][] = [
  ["tertiary", "#d5d1c8", "#ffffff", 12, [[10, 0.5], [12, 1.4]]],
  ["secondary", "#cfcabd", "#ffffff", 16, [[9, 0.7], [12, 2.2]]],
  ["primary", "#dcb96a", "#fce9ae", 20, [[7, 0.9], [12, 3.2]]],
  ["motorway", "#c98a2e", "#f8bd5a", 30, [[6, 1.2], [12, 4.6]]],
];
const fill = (id: string, color: any, extra = {}) => ({ id, type: "fill", source: V, "source-layer": id, paint: { "fill-color": color, ...extra } });
const road = (cls: string, part: string, color: string, width: any) => ({
  id: `${cls}-${part}`, type: "line", source: V, "source-layer": "roads", filter: ["==", ["get", "class"], cls],
  layout: { "line-cap": "round", "line-join": "round" }, paint: { "line-color": color, "line-width": width },
});
/** a world's name, and how many more share its building from `least` worlds up */
const named = (least: number) => ["case", [">=", ["coalesce", ["get", "w"], 1], least],
  ["format", ["get", "n"], {}, "\n", {}, ["concat", "+", ["to-string", ["-", ["get", "w"], 1]], " more"], { "font-scale": 0.8, "text-color": "#7a5c36" }],
  ["format", ["get", "n"], {}]];
/** a place's name, with its name in the local language below */
const local = ["case", ["has", "l"], ["format", ["get", "n"], {}, "\n", {}, ["get", "l"], { "font-scale": 0.75 }], ["format", ["get", "n"], {}]];
const text = (id: string, layer: string, layout: any, paint = {}, more = {}) => ({
  id, type: "symbol", source: V, "source-layer": layer,
  layout: { "text-font": ["Noto Sans"], "text-field": ["get", "n"], "text-padding": 6, "symbol-sort-key": ["get", "k"], ...layout },
  paint: { "text-color": "#3c3c3c", "text-halo-color": "#ffffff", "text-halo-width": 1.5, ...paint }, ...more,
});
const layers = (): any[] => [
  { id: "water", type: "background", paint: { "background-color": "#a9d3de" } },
  fill("land", "#f3f1ea", { "fill-outline-color": "#8fbecb" }),
  fill("urban", "#e9e6df"),
  fill("core", "#dedad2"),
  fill("parks", "#cbe6c3"),
  fill("homes", ["interpolate", ["linear"], ["coalesce", ["get", "w"], 1], 1, "#cfcac0", 2, "#bdb5a8", 10, "#9a8f80", 40, "#7d7264"], { "fill-outline-color": "#b9b3a7" }),
  { id: "streets-case", type: "line", source: V, "source-layer": "streets", minzoom: 13, paint: { "line-color": "#d3cec3", "line-width": wider(metres(8, [[12, 0.3], [13, 0.8]])) } },
  { id: "streets", type: "line", source: V, "source-layer": "streets", layout: { "line-cap": "round" }, paint: { "line-color": "#ffffff", "line-width": metres(8, [[12, 0.3], [13, 0.8]]) } },
  ...ROADS.map(([c, line, , m, low]) => road(c, "case", line, wider(metres(m, low)))),
  ...ROADS.map(([c, , face, m, low]) => road(c, "face", face, metres(m, low))),
  text("world-names", "worlds", { "text-field": ["step", ["zoom"], named(5), 17.5, named(2)], "text-size": ["interpolate", ["linear"], ["zoom"], 12, 10.5, 17, 14], "text-max-width": 9 }, {}, { minzoom: 12.5, filter: ["<=", ["get", "f"], ["zoom"]] }),
  { id: "found-dots", type: "circle", source: "found", paint: {
    "circle-radius": ["interpolate", ["linear"], ["zoom"], 8, 2, 12, 3.5, 16, 6], "circle-color": "#d93025", "circle-opacity": 0.85,
    "circle-stroke-color": "#ffffff", "circle-stroke-width": ["interpolate", ["linear"], ["zoom"], 9, 0, 12, 1.2] } },
  text("hood-names", "places", {
    "text-field": local, "text-size": ["interpolate", ["linear"], ["zoom"], 12.5, 12, 16, 16], "text-letter-spacing": 0.06, "text-max-width": 8, "text-padding": 14,
  }, { "text-color": "#5b6b86", "text-halo-width": 2 }, { minzoom: 12.6, maxzoom: 16.6, filter: ["==", ["get", "t"], "hood"] }),
  text("place-names", "places", {
    "text-field": ["step", ["zoom"], ["get", "n"], 10.5, local], "text-letter-spacing": 0.02,
    "text-size": ["interpolate", ["linear"], ["zoom"], 8, ["case", ["<", ["get", "k"], 10], 14, 11], 13, ["case", ["<", ["get", "k"], 10], 24, 19]],
  }, { "text-color": "#2f2f2f", "text-halo-width": 2 }, { maxzoom: 14.5, filter: ["==", ["get", "t"], "town"] }),
  pinText("found-names", "found", ["has", "n"], "#b3261e"),
  { id: "near-dots", type: "circle", source: "picked", paint: {
    "circle-radius": ["case", ["get", "self"], 9, 6], "circle-color": ["case", ["get", "self"], "#c5221f", "#1a73e8"], "circle-stroke-color": "#ffffff", "circle-stroke-width": 2 } },
  pinText("near-names", "picked", ["!", ["get", "self"]], "#174ea6"),
  { ...pinText("self-name", "picked", ["get", "self"], "#8c1d18"), minzoom: 0 },
];
function pinText(id: string, source: string, filter: any, color: string): any {
  return { id, type: "symbol", source, filter,
    layout: { "text-font": ["Noto Sans"], "text-field": ["get", "n"], "text-size": id === "self-name" ? 15 : 13, "text-anchor": "top", "text-offset": [0, 0.7], "text-max-width": 10, "symbol-sort-key": ["get", "k"] },
    paint: { "text-color": color, "text-halo-color": "#ffffff", "text-halo-width": 2 } };
}

/** One tile file by HTTP Range. A server that ignores Range (a bare pages.dev address) sends the whole file: keep it and cut from it. */
class Part {
  private whole: Promise<ArrayBuffer> | null = null;
  constructor(private url: string) {}
  async bytes(from: number, to: number, signal?: AbortSignal): Promise<ArrayBuffer> {
    if (!this.whole) {
      const r = await fetch(this.url, { headers: { Range: `bytes=${from}-${to - 1}` }, signal });
      if (r.status === 206) return r.arrayBuffer();
      if (!r.ok) throw new Error(`map tiles: HTTP ${r.status}`);
      void r.body?.cancel();
      if (!this.whole) { // one download for all, not tied to one tile's signal
        this.whole = fetch(this.url).then((x) => x.arrayBuffer());
        this.whole.catch(() => (this.whole = null));
      }
    }
    return (await this.whole!).slice(from, to);
  }
}
/** The archive the parts make when put end to end. */
class Tiles implements Source {
  private parts: Part[];
  constructor(private key: string, urls: string[], private size: number) { this.parts = urls.map((u) => new Part(u)); }
  getKey() { return this.key; }
  async getBytes(offset: number, length: number, signal?: AbortSignal): Promise<RangeResponse> {
    const end = offset + length, reads: Promise<ArrayBuffer>[] = [];
    for (let k = Math.floor(offset / this.size); k < this.parts.length && k * this.size < end; k++)
      reads.push(this.parts[k].bytes(Math.max(0, offset - k * this.size), Math.min(this.size, end - k * this.size), signal));
    const got = await Promise.all(reads);
    return { data: got.length === 1 ? got[0] : await new Blob(got).arrayBuffer() };
  }
}

export async function openMap(host: HTMLElement, ix: MapIndex, opts: { hash: string; pick(idx: number): void; moved(hash: string): void; covered(): number }): Promise<CityMap> {
  const file = (f: string) => new URL(f, base) + "?v=" + ix.hash[f];
  const raw = await (await fetch(file("at.bin"))).arrayBuffer();
  if (raw.byteLength !== ix.n * 4) throw new Error("the map's positions are incomplete");
  const grid = new Uint16Array(raw), n = ix.n, [x0, y0, x1, y1] = ix.bounds;
  const at = (i: number): [number, number] => [x0 + (grid[i] / 65535) * (x1 - x0), y0 + (grid[n + i] / 65535) * (y1 - y0)];
  let homes: Map<number, number[]> | null = null; // built on the first click

  maplibregl.setWorkerUrl(workerUrl);
  const tiles = new Protocol();
  tiles.add(new PMTiles(new Tiles("city", ix.tiles.map(file), ix.part)));
  maplibregl.addProtocol("pmtiles", tiles.tile);
  const none: any = { type: "FeatureCollection", features: [] };
  const parse = (h: string) => { const m = /^#([\d.]+)\/(-?[\d.]+)\/(-?[\d.]+)$/.exec(h); return m ? { zoom: +m[1], center: [+m[3], +m[2]] as [number, number] } : null; };
  const from = parse(opts.hash);
  const land = ix.land as [number, number, number, number];
  const map = new maplibregl.Map({
    container: host, minZoom: 8, maxZoom: 19,
    ...(from ?? { bounds: land, fitBoundsOptions: { padding: 20 } }),
    attributionControl: { compact: true, customAttribution: "World data: VRChat public listings" },
    localIdeographFontFamily: '"Noto Sans CJK JP", "Hiragino Sans", "Yu Gothic", sans-serif',
    style: { version: 8, sources: {
      [V]: { type: "vector", url: "pmtiles://city" },
      found: { type: "geojson", data: none }, picked: { type: "geojson", data: none },
    }, layers: layers() },
  } as any);
  map.addControl(new maplibregl.NavigationControl({ showCompass: false }), "bottom-right");
  map.dragRotate.disable();
  map.touchZoomRotate.disableRotation();
  (window as any).__map = map; // for the browser checks
  await new Promise<void>((r) => map.once("load", () => r()));

  map.on("moveend", () => {
    const { lng, lat } = map.getCenter();
    opts.moved(`#${+map.getZoom().toFixed(2)}/${+lat.toFixed(6)}/${+lng.toFixed(6)}`);
  });
  const point = (i: number, properties: any) => ({ type: "Feature", properties: { r: i, ...properties }, geometry: { type: "Point", coordinates: at(i) } });
  const put = (source: string, features: any[]) => (map.getSource(source) as any).setData({ type: "FeatureCollection", features });
  const clickable = ["near-dots", "near-names", "found-dots", "found-names", "world-names", "homes"];
  map.on("click", (e) => {
    const { x, y } = e.point, near = matchMedia("(pointer: coarse)").matches ? 12 : 4; // forgive a near miss
    const hit = map.queryRenderedFeatures(e.point, { layers: clickable })[0]
      ?? map.queryRenderedFeatures([[x - near, y - near], [x + near, y + near]], { layers: clickable })[0];
    if (hit) opts.pick(hit.properties.r);
  });
  for (const layer of clickable) {
    map.on("mouseenter", layer, () => (map.getCanvas().style.cursor = "pointer"));
    map.on("mouseleave", layer, () => (map.getCanvas().style.cursor = ""));
  }

  const frame = (list: number[]) => {
    const b = new maplibregl.LngLatBounds();
    for (const i of list) b.extend(at(i));
    if (list.length) map.fitBounds(b, { padding: 70, maxZoom: 16 });
  };
  return {
    found(idx, top) {
      const names = new Map(top.map((w) => [w.idx, w.name]));
      put("found", idx.map((i, k) => point(i, names.has(i) ? { k, n: names.get(i) } : { k })));
    },
    select(me, similar) {
      put("picked", me ? [...similar.map((w, k) => point(w.idx, { n: w.name, k, self: false })), point(me.idx, { n: me.name, k: -1, self: true })] : []);
    },
    show(i) {
      const below = opts.covered(); // px of the map under the phone's panel
      const p = map.project(at(i)), w = map.getContainer().clientWidth, h = map.getContainer().clientHeight - below;
      const inView = p.x > w * 0.1 && p.x < w * 0.9 && p.y > h * 0.1 && p.y < h * 0.9;
      if (!inView || map.getZoom() < 14) map.flyTo({ center: at(i), zoom: Math.max(map.getZoom(), 16), offset: [0, -below / 2] });
    },
    frame,
    building(i) {
      if (!homes) {
        homes = new Map();
        for (let j = 0; j < n; j++) {
          const k = grid[j] * 65536 + grid[n + j], l = homes.get(k);
          if (l) l.push(j); else homes.set(k, [j]);
        }
      }
      return homes.get(grid[i] * 65536 + grid[n + i])!;
    },
    go(h) { const to = parse(h); if (to) map.jumpTo(to); else map.fitBounds(land, { padding: 20, animate: false }); },
    resize() { map.resize(); },
  };
}
