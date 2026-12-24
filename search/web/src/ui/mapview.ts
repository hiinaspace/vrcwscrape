// Map view: the same search, filters and detail panel around the city map instead of the list.
// The map code (MapLibre) and its data are fetched only when the view is first opened.
import type { CityMap, Named } from "../citymap";
import { MapIndex, mapIndex } from "../mapindex";
import type { Sort } from "../engine";
import type { Ctx } from "./ctx";
import { State, facetCount, filtersOf, mapPos } from "./state";
import { $ } from "./util";

const DOTS = 5000; // most search hits drawn at once

export function createMapView(ctx: Ctx, hooks: { open(id: string): void; commit(push: boolean): void; refresh(): void; reopen(): void }) {
  const eng = ctx.eng, body = document.body;
  let ix: MapIndex | null = null, map: CityMap | null = null, loading: Promise<void> | null = null;
  let side: "results" | "filters" = "results";
  let last: { idx: number[]; named: Named[] } = { idx: [], named: [] };
  let picked: { me: Named | null; similar: Named[] } = { me: null, similar: [] };
  const on = () => ctx.state.view === "map" && !!ix;

  const note = (t: string) => { const el = $("#map-note"); el.textContent = t; el.hidden = !t; };
  function layout() {
    const m = on();
    body.classList.toggle("map-view", m);
    body.dataset.side = side;
    $("#mapwrap").hidden = !m;
    $("#side-tabs").hidden = !m;
    document.querySelectorAll<HTMLElement>("#views [data-view]").forEach((b) => b.setAttribute("aria-pressed", String((b.dataset.view === "map") === m)));
    document.querySelectorAll<HTMLElement>("#side-tabs [data-side]").forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.side === side)));
    map?.resize();
  }
  function fold(closed: boolean) {
    body.classList.toggle("side-closed", closed);
    const b = $("#side-toggle");
    b.textContent = closed ? "›" : "‹";
    b.title = closed ? "Show the sidebar" : "Hide the sidebar";
    b.setAttribute("aria-label", b.title);
    b.setAttribute("aria-expanded", String(!closed));
    map?.resize();
  }
  /** fetch and start the map once */
  function start(): Promise<void> {
    return (loading ??= (async () => {
      note("Loading the map…");
      const { openMap } = await import("../citymap");
      map = await openMap($("#map"), ix!, {
        hash: mapPos.hash,
        moved: (h) => { mapPos.hash = h; if (on()) hooks.commit(false); },
        covered: () => (matchMedia("(max-width:760px)").matches && picked.me ? $("#detail").clientHeight : 0),
        pick: (i) => void eng.info([i]).then(([w]) => hooks.open(w.id)),
      });
      note("");
      map.found(last.idx, last.named);
      map.select(picked.me, picked.similar);
      if (picked.me) map.show(picked.me.idx);
    })().catch((e) => { console.error(e); loading = null; note("The map failed to load. Switch to the list and back to try again."); }));
  }
  function sync() {
    layout();
    if (on()) void start();
  }

  return {
    async init() {
      // the button appears only when this build has a map of exactly these worlds
      const found = await mapIndex();
      if (found && found.version === eng.m.version && found.n === eng.m.n) ix = found;
      $("#views").hidden = !ix;
      fold(localStorage.getItem("vrcw-side") === "closed");
      $("#side-toggle").addEventListener("click", () => {
        const closed = !body.classList.contains("side-closed");
        localStorage.setItem("vrcw-side", closed ? "closed" : "open");
        fold(closed);
      });
      $("#side-tabs").addEventListener("click", (e) => {
        const b = (e.target as HTMLElement).closest("[data-side]") as HTMLElement | null; if (!b) return;
        side = b.dataset.side as typeof side; layout();
      });
      $("#views").addEventListener("click", (e) => {
        const v = (e.target as HTMLElement).closest<HTMLElement>("[data-view]")?.dataset.view as State["view"] | undefined;
        if (!v || v === ctx.state.view) return;
        ctx.state.view = v;
        hooks.commit(true);
        sync();
        hooks.refresh();
        hooks.reopen();
      });
      sync();
    },
    /** the address changed by Back or Forward */
    sync() {
      const h = location.hash;
      if (on() && h !== mapPos.hash) { mapPos.hash = h; map?.go(h); }
      sync();
    },
    neighbours: (i: number) => (on() && map ? map.building(i) : []),
    async found(top: number[], names: string[], total: number, sort: Sort, current: () => boolean) {
      if (!on()) return;
      const s = ctx.state;
      if (!s.q.trim() && !facetCount(s)) last = { idx: [], named: [] }; // nothing asked for: just the map
      else {
        const r = await eng.query({ q: s.q, filters: filtersOf(s), sort, asc: s.asc, limit: DOTS, facets: false });
        if (!current()) return;
        last = { idx: r.idx, named: top.map((idx, k) => ({ idx, name: names[k] })) };
        if (total > DOTS) $("#summary").textContent += ` · first ${DOTS.toLocaleString()} on the map`;
      }
      map?.found(last.idx, last.named);
    },
    shown(me: Named | null, similar: Named[]) {
      const moved = me && me.idx !== picked.me?.idx;
      picked = { me, similar };
      if (!on()) return;
      if (moved && body.classList.contains("side-closed")) fold(false); // the panel is where a world is shown
      map?.select(me, similar);
      if (moved) map?.show(me.idx);
    },
  };
}
