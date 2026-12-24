// What the map's data files are; small, so every visit can check whether there is a map of this build's worlds.
export interface MapIndex { version: number; n: number; /** the PMTiles archive, cut into files of `part` bytes */ tiles: string[]; part: number; bounds: number[]; land: number[]; hash: Record<string, string> }

export const base = new URL("./map/", document.baseURI);
export async function mapIndex(): Promise<MapIndex | null> {
  try {
    const r = await fetch(new URL("map.json", base), { cache: "no-cache" });
    return r.ok && /json/.test(r.headers.get("content-type") ?? "") ? await r.json() : null;
  } catch { return null; }
}

