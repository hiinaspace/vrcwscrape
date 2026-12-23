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
const text = (id, layer, layout, paint = {}, more = {}) => ({
  id, type: "symbol", source, "source-layer": layer,
  layout: { "text-font": ["Noto Sans"], "text-field": ["get", "n"], "text-padding": 6, "symbol-sort-key": ["get", "k"], ...layout },
  paint: { "text-color": "#3c3c3c", "text-halo-color": "#ffffff", "text-halo-width": 1.5, ...paint },
  ...more,
});

const map = new maplibregl.Map({
  container: "map",
  hash: true,
  center: [0, 0],
  zoom: 9,
  minZoom: 7,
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
      fill("homes", "#cfcac0", { "fill-outline-color": "#b9b3a7" }),
      { id: "streets-case", type: "line", source, "source-layer": "streets", minzoom: 13, paint: { "line-color": "#d3cec3", "line-width": wider(metres(8, [[12, 0.3], [13, 0.8]])) } },
      { id: "streets", type: "line", source, "source-layer": "streets", layout: { "line-cap": "round" }, paint: { "line-color": "#ffffff", "line-width": metres(8, [[12, 0.3], [13, 0.8]]) } },
      ...ROADS.map(([c, line, , m, low]) => road(c, "case", line, wider(metres(m, low)))),
      ...ROADS.map(([c, , face, m, low]) => road(c, "face", face, metres(m, low))),
      text("world-names", "worlds", { "text-size": ["interpolate", ["linear"], ["zoom"], 12, 10.5, 17, 14], "text-max-width": 9 }, {}, { minzoom: 12.5 }),
      text("place-names", "places", {
        "text-size": ["interpolate", ["linear"], ["zoom"], 8, ["case", ["<", ["get", "k"], 10], 14, 11], 13, ["case", ["<", ["get", "k"], 10], 24, 19]],
        "text-letter-spacing": 0.02,
      }, { "text-color": "#2f2f2f", "text-halo-width": 2 }, { maxzoom: 14.5 }),
    ],
  },
});
map.addControl(new maplibregl.NavigationControl({ showCompass: false }), "bottom-right");
map.dragRotate.disable();
map.touchZoomRotate.disableRotation();
window.__map = map; // for the screenshot tool

const card = new maplibregl.Popup({ maxWidth: "300px" });
function show(world, at) {
  const box = document.createElement("div");
  const line = (tag, value) => Object.assign(box.appendChild(document.createElement(tag)), { textContent: value });
  line("b", world.n);
  line("small", `by ${world.a}, ${world.v.toLocaleString()} visits`);
  box.appendChild(document.createElement("br"));
  Object.assign(line("a", "Open in VRChat"), { href: `https://vrchat.com/home/world/${world.id}`, target: "_blank", rel: "noreferrer" });
  card.setLngLat(at).setDOMContent(box).addTo(map);
}
map.on("click", (e) => {
  const home = map.queryRenderedFeatures(e.point, { layers: ["world-names", "homes"] })[0];
  if (!home) return;
  const world = home.properties.id
    ? home
    : map.querySourceFeatures(source, { sourceLayer: "worlds", filter: ["==", ["get", "r"], home.properties.r] })[0];
  if (world) show(world.properties, world.geometry.coordinates);
});
for (const layer of ["homes", "world-names"]) {
  map.on("mouseenter", layer, () => (map.getCanvas().style.cursor = "pointer"));
  map.on("mouseleave", layer, () => (map.getCanvas().style.cursor = ""));
}
