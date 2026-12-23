"""Thin blocks and sharp main-road corners in real cities, from OpenStreetMap.

uv run python scripts/citymap_osm_compare.py <cache dir>. The target for road_checks and
thin_blocks. Dual carriageways are left out, or their medians would count as blocks.
"""

import json
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

import numpy as np
import shapely
import shapely.geometry as sg

S = Path(sys.argv[1])
S.mkdir(exist_ok=True)
C = {
    "Portland, US (centre and suburbs)": (45.52, -122.62),
    "Leeds, UK": (53.80, -1.54),
    "Sapporo, JP": (43.05, 141.36),
    "Nantes, FR": (47.22, -1.55),
    "Salem, US (town edge)": (44.94, -123.03),
}


def turn(a, b):
    return 180 - np.degrees(np.arccos(np.clip(a @ b, -1, 1)))


for n, (la, lo) in C.items():
    f = S / (n.split(",")[0] + ".json")
    if not f.exists():
        d = 0.045
        e = d / np.cos(np.radians(la))
        kinds = "motorway|trunk|primary|secondary|tertiary|residential|unclassified"
        box = f"{la - d},{lo - e},{la + d},{lo + e}"
        q = (
            f'[out:json][timeout:60];way["highway"~"^({kinds}|living_street)$"]({box});'
            "out geom;"
        )
        r = urllib.request.Request(
            "https://overpass-api.de/api/interpreter",
            urllib.parse.urlencode({"data": q}).encode(),
            {"User-Agent": "street-stats/1.0", "Accept": "*/*"},
        )
        for _ in range(2):
            try:
                f.write_bytes(urllib.request.urlopen(r, timeout=70).read())
                break
            except Exception as x:
                print(n, "fetch failed", x)
                time.sleep(8)
        time.sleep(3)
    if not f.exists():
        continue
    W = json.loads(f.read_text())["elements"]
    k = 111319.49
    c = np.cos(np.radians(la))
    L = [
        (
            w["tags"]["highway"],
            w["tags"].get("oneway") == "yes"
            or w["tags"].get("junction") == "roundabout",
            np.array(
                [((p["lon"] - lo) * k * c, (p["lat"] - la) * k) for p in w["geometry"]]
            ),
            w["nodes"],
        )
        for w in W
    ]
    # drop one-way majors (dual carriageways) so their medians don't count as blocks
    keep = [
        x
        for h, o, x, _ in L
        if not (o and h in ("motorway", "trunk", "primary", "secondary", "tertiary"))
    ]
    B = shapely.get_parts(
        shapely.polygonize([shapely.union_all([sg.LineString(x) for x in keep])])
    )
    B = B[shapely.area(B) > 300]
    ef = 2 * shapely.area(B) / shapely.length(B)
    th = (ef < 30) & (shapely.length(B) > 500)
    # corners where a two-way main road carries on: per 100 km
    ends = {}
    km = 0
    for h, o, x, nd in L:
        if h not in ("primary", "trunk", "secondary") or o or len(x) < 2:
            continue
        km += np.hypot(*np.diff(x, axis=0).T).sum() / 1000
        ln = sg.LineString(x)
        r = min(120, ln.length)
        for nid, a, b in (
            (nd[0], x[0], ln.interpolate(r)),
            (nd[-1], x[-1], ln.interpolate(ln.length - r)),
        ):
            v = np.array(b.coords[0]) - a
            ends.setdefault((h, nid), []).append(v / max(np.hypot(*v), 1e-9))
    cor = sum(len(v) == 2 and turn(*v) > 60 for v in ends.values())
    ins = 0
    for h, o, x, _ in L:
        if h in ("primary", "trunk", "secondary") and not o:
            ln = sg.LineString(x)
            s = np.arange(120, ln.length - 120, 20)
            if len(s):
                P = [
                    shapely.get_coordinates(shapely.line_interpolate_point(ln, s + z))
                    for z in (-120, 0, 120)
                ]
                a = P[0] - P[1]
                b = P[2] - P[1]
                g = 180 - np.degrees(
                    np.arccos(
                        np.clip((a * b).sum(1) / np.hypot(*a.T) / np.hypot(*b.T), -1, 1)
                    )
                )
                m = g > 60
                ins += int((m & ~np.r_[False, m[:-1]]).sum())
    print(
        f"{n}: blocks {len(B)}, thin {th.sum()} ({100 * th.mean():.1f}%),"
        f" main road km {km:.0f}, corners over 60 deg per 100 km"
        f" {100 * (cor + ins) / max(km, 1):.1f}"
    )
