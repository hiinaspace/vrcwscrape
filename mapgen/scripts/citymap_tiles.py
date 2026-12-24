"""Write map layers as GeoJSON lines and pack them into one PMTiles file.

The map is flat metres. It is placed on the equator, where web-mercator metres are true,
so a web map library can show it without a custom projection.

    citymap_tiles.py <net.pkl> <fill dir> <worlds.parquet> <names.json> <out.pmtiles>
        [<world_order.parquet> <data version>]

With the last two it writes the map for the search site: worlds are numbered in the
site's index order (its ``build_index.py`` writes that file), carry no more than their
label needs, and ``x`` marks those tagged adult or sexual. ``at.bin`` (every world's
position) and ``map.json`` go beside the tiles, which are cut into ``city-0.bin``,
``city-1.bin`` and so on: Cloudflare Pages takes files up to 25 MiB, and serves byte
ranges only of file types it caches, which .pmtiles is not.
"""

import hashlib
import json
import pickle
import shutil
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import polars as pl
import shapely
from scipy import ndimage as ndi
from scipy.spatial import KDTree

from mapgen.citymap import draw

M = 111319.49079327358  # metres per degree at the equator
PART = 16_000_000  # bytes of tiles in one file for the search site
net_pkl, fill_dir, worlds, names_json, out = map(Path, sys.argv[1:6])
order, version = (Path(sys.argv[6]), int(sys.argv[7])) if sys.argv[6:] else (None, 0)
tmp = out.with_suffix(".layers")
tmp.mkdir(parents=True, exist_ok=True)
t, net, towns, mass = pickle.loads(net_pkl.read_bytes())
t0 = time.time()


def tick(m):
    print(f"{time.time() - t0:6.1f}s {m}", flush=True)


def write(name, geoms, props, minzoom, maxzoom=16):
    """One feature per line; ``minzoom`` is a number or one per feature."""
    g = shapely.transform(np.asarray(geoms, dtype=object), lambda c: c / M)
    text = shapely.to_geojson(g)
    mz = np.broadcast_to(minzoom, len(text))
    with (tmp / f"{name}.geojsonl").open("w") as f:
        for s, p, z in zip(text, props, mz, strict=True):
            zooms = json.dumps({"minzoom": int(z), "maxzoom": maxzoom})
            f.write(
                f'{{"type":"Feature","tippecanoe":{zooms},"properties":'
                f'{json.dumps(p, ensure_ascii=False)},"geometry":{s}}}\n'
            )
    tick(f"{name} {len(text)}")


def tint(level):
    """Built-up ground as polygons, from the same smoothed density the renderer uses."""
    from skimage.measure import find_contours

    g = ndi.gaussian_filter(t.fine, 150 / t.cell)
    rings = [
        shapely.Polygon(t.to_world(c)).buffer(0)
        for c in find_contours(np.pad(g, 1), level)
        if len(c) > 8
    ]
    rings.sort(key=lambda p: -p.area)
    shape = shapely.Polygon()
    for r in rings:  # a ring inside another is a hole
        shape = shape.symmetric_difference(r)
    return shape.intersection(t.land)


write("land", shapely.get_parts(t.land), [{}] * len(t.land.geoms), 0)
for name, level in (("urban", 7e-4), ("core", 1.8e-3)):
    parts = [p for p in shapely.get_parts(tint(level)) if p.geom_type == "Polygon"]
    write(name, parts, [{}] * len(parts), 7)
gate = {"motorway": 0, "primary": 7, "secondary": 9, "tertiary": 10}
write(
    "roads",
    [shapely.LineString(x) for x in net.lines],
    [{"class": k} for k in net.cls],
    [gate[k] for k in net.cls],
)

districts = shapely.from_wkb(pl.read_parquet(fill_dir / "districts.parquet")["geom"])
side = draw.streets(net, districts)
side = side[shapely.length(side) > 3]
write("streets", side, [{}] * len(side), 12)

lots = pl.read_parquet(fill_dir / "lots.parquet")
# a vacant lot, kept for a later world, stays bare ground
green = lots.filter(~pl.col("kind").is_in(["lot", "vacant"]))
g = shapely.from_wkb(green["lot"])
g = g[shapely.area(g) > 60]
write("parks", g, [{}] * len(g), 12)

homes = lots.filter((pl.col("kind") == "lot") & (pl.col("row") >= 0))
d = pl.read_parquet(
    worlds, columns=["world_id", "name", "visits", "author_name", "tags"]
)
everyone = d["world_id"]
# worlds that share a building have the same footprint; the most visited one names it
homes = (
    homes.with_columns(v=d["visits"].fill_null(0).gather(homes["row"]))
    .sort("v", descending=True, maintain_order=True)
    .group_by("pad", maintain_order=True)
    .agg(pl.col("row").first(), pl.col("lot").first(), pl.col("row").alias("all"))
)
d = d[homes["row"].to_numpy()]
pads = shapely.from_wkb(homes["pad"])
crowd = homes["all"].list.len().to_numpy()
big = np.flatnonzero(crowd > 1)  # a shared building is larger, within its lot
lot = shapely.from_wkb(homes["lot"][big])
grown = shapely.intersection(
    shapely.buffer(lot, -1.5), shapely.buffer(pads[big], 6.0, join_style="mitre")
)
tree = shapely.STRtree(pads)
for i, q in enumerate(big):  # keep clear of a house built beside it later
    near = tree.query(grown[i], predicate="intersects")
    near = near[near != q]
    if len(near):
        grown[i] = grown[i].difference(shapely.union_all(pads[near]).buffer(2.0))
grown = shapely.union(pads[big], grown)
pads[big] = [max(shapely.get_parts(g), key=lambda p: p.area) for g in grown]
tick(f"{len(big)} shared buildings, the biggest holds {crowd.max()}")
# slivers vanish when a tile rounds its coordinates; give every world a visible building
b = shapely.bounds(pads)
thin = np.minimum(b[:, 2] - b[:, 0], b[:, 3] - b[:, 1]) < 3.0
pads[thin] = shapely.buffer(shapely.centroid(pads[thin]), 2.5, cap_style="square")
tick(f"{thin.sum()} thin buildings widened")
num = np.arange(len(everyone))  # a world's number on the page that shows the map
if order:
    site = pl.read_parquet(order).with_row_index("num")
    num = everyone.to_frame().join(
        site, on="world_id", how="left", maintain_order="left"
    )["num"]
    if num.null_count() or len(site) != len(everyone):
        raise SystemExit("the map and the search site hold different worlds")
    num = num.to_numpy()
adult = d["tags"].list.eval(pl.element().is_in(["content_adult", "content_sex"]))
adult = adult.list.any().fill_null(False).to_list()
mine = num[homes["row"].to_numpy()].tolist()
tower = (
    [
        {"r": r} | ({"w": len(q)} if len(q) > 1 else {}) | ({"x": 1} if x else {})
        for r, q, x in zip(mine, homes["all"].to_list(), adult, strict=True)
    ]
    if order
    else [
        {"r": r, "w": len(q), "all": json.dumps(q)} if len(q) > 1 else {"r": r}
        for r, q in zip(homes["row"].to_list(), homes["all"].to_list(), strict=True)
    ]
)
write("homes", pads, tower, 14)

# A world's name first shows at the zoom where it has enough visits by the measure of
# the whole map and is the most visited one around it. Without the first rule a world
# nobody visits, alone in a field, is labelled beside the towns.
ENOUGH = {12: 3e6, 13: 1e6, 14: 1e5, 15: 1e4, 16: 1e3, 17: 1e2}
at = shapely.get_coordinates(shapely.centroid(pads))
rank = np.empty(len(at), int)
rank[np.argsort(-d["visits"].to_numpy(), kind="stable")] = np.arange(len(at))
seen = d["visits"].fill_null(0).to_numpy()
first = np.full(len(at), 18)  # from zoom 18 every world may show its name
for z in range(17, 11, -1):
    reach = 110 * 78271.5 / 2**z  # 110 px between label centres
    alive = np.flatnonzero(seen >= ENOUGH[z])
    sub = KDTree(at[alive])
    near = sub.query_ball_point(at[alive], reach / 2)
    best = np.array([rank[alive[n]].min() for n in near])
    first[alive[best == rank[alive]]] = z
props = [
    {"r": r, "id": w, "n": n, "a": a, "v": v, "k": k, "f": f}
    | ({"w": c} if c > 1 else {})
    for r, w, n, a, v, k, f, c in zip(
        homes["row"].to_list(),
        d["world_id"].to_list(),
        d["name"].to_list(),
        d["author_name"].to_list(),
        d["visits"].to_list(),
        rank.tolist(),
        first.tolist(),
        crowd.tolist(),
        strict=True,
    )
]
if order:
    slim = zip(mine, adult, props, strict=True)
    props = [
        {k: p[k] for k in ("n", "k", "f", "w") if k in p}
        | {"r": r}
        | ({"x": 1} if x else {})
        for r, x, p in slim
    ]
write("worlds", [shapely.Point(p) for p in at], props, np.minimum(first, 16))

# towns first, then neighbourhoods, each by size: the order in which labels win a place
places = json.loads(names_json.read_text())
places.sort(key=lambda p: (p["kind"] == "hood", -p["worlds"]))
write(
    "places",
    [shapely.Point(p["at"]) for p in places],
    [
        {"n": p["name"], "k": i, "t": p["kind"]}
        | ({"l": p["local"]} if p["local"] else {})
        for i, p in enumerate(places)
    ],
    [0 if p["kind"] == "town" else 12 for p in places],
)
out.unlink(missing_ok=True)
layers = [f"-L{p.stem}:{p}" for p in sorted(tmp.glob("*.geojsonl"))]
subprocess.run(
    ["tippecanoe", "-o", out, "-Z6", "-z16", "-r1", "--no-feature-limit"]
    + ["--no-tile-size-limit", "--no-tiny-polygon-reduction", "-q", "--buffer=8"]
    + layers,
    check=True,
)
shutil.rmtree(tmp)
tick(f"{out} {out.stat().st_size / 1e6:.1f} MB")
if order:
    whole = out.read_bytes()
    out.unlink()
    parts = []
    for i in range(0, len(whole), PART):
        parts.append(f"{out.stem}-{len(parts)}.bin")
        (out.parent / parts[-1]).write_bytes(whole[i : i + PART])
    # everyone's position as two 16-bit numbers across the map, all x then all y
    where = np.empty((len(everyone), 2))
    for p, q in zip(at, homes["all"].to_list(), strict=True):
        where[num[q]] = p
    lo, hi = where.min(0), where.max(0)
    grid = np.round((where - lo) / (hi - lo) * 65535).astype("<u2")
    (out.parent / "at.bin").write_bytes(grid.T.tobytes())
    files = {
        f: hashlib.sha256((out.parent / f).read_bytes()).hexdigest()[:16]
        for f in (*parts, "at.bin")
    }
    index = {
        "version": version,
        "n": len(everyone),
        "tiles": parts,
        "part": PART,
        "bounds": [*(lo / M).tolist(), *(hi / M).tolist()],
        "land": [v / M for v in t.land.bounds],
        "hash": files,
    }
    (out.parent / "map.json").write_text(json.dumps(index))
