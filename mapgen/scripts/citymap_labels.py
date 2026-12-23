"""Placeholder labels: town names written by hand from keywords, worlds by visits."""

import pickle
import sys
from pathlib import Path

import numpy as np
import polars as pl
from scipy.spatial import KDTree

NAMES = """Midtown;Rainyside;Slumber Bay;Club District;Café Quarter;Hub Central
Horror Hollow;Winterton;Bedroom Point;Furry Harbor;Korea Town;Beachside;Pinewood
Stargaze Hills;Roleplay City;Festival Hill;Protogen Point;Voidfields;Japan Gate
Afterdark;Sakura Coast;Airfield Island;Bar Street;Cuddle Cove;Avatar Exchange
Galactic Outpost;Speedway;Avatar Museum;Testlands;Apartment Row;Game Island
Chinese Quarter;Avatar City;Gallery Row;Pizzeria Flats;Homestead"""
NAMES = [n for row in NAMES.split("\n") for n in row.split(";")]

src, style, parquet = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
fill_pkl = Path(sys.argv[4]) if len(sys.argv) > 4 and sys.argv[4] != "-" else None
t, net, towns, mass = pickle.loads((src / f"{style}.pkl").read_bytes())
if (
    len(sys.argv) > 5
):  # names belong to the worlds: carry them over from the first layout
    old = Path(sys.argv[5])
    _, _, old_towns, _ = pickle.loads((old / f"{style}.pkl").read_bytes())
    was = KDTree(old_towns).query(np.load(old / "xy.npy"))[1]
    near = KDTree(np.load(src / "xy.npy")).query(towns, k=400)[1]
    votes = np.array([np.bincount(was[n], minlength=len(NAMES)) for n in near])
    NAMES_OLD, NAMES = NAMES, [""] * len(towns)
    for k in np.argsort(-votes.max(axis=1)):
        best = int(np.argmax(votes[k]))
        if votes[k, best] > 0:
            NAMES[k] = NAMES_OLD[best]
            votes[:, best] = 0
    print("unnamed towns", [i for i, n in enumerate(NAMES) if not n])
assert len(towns) == len(NAMES)


def spaced(at, text, size, width_m, px=1500, height=1000, centre=None):
    """Greedy placement in priority order; drop what would overlap."""
    boxes, out = [], []
    m = width_m / px
    for p, s, z in zip(at, text, size, strict=True):
        wide = sum(1.0 if ord(ch) > 0x2E80 else 0.56 for ch in s) * z * 1.39 * m
        b = (p[0] - wide / 2, p[1] - z * m, p[0] + wide / 2, p[1] + z * m)
        if centre is not None and (
            b[0] < centre[0] - width_m / 2
            or b[2] > centre[0] + width_m / 2
            or abs(p[1] - centre[1]) > width_m * height / px / 2 - 2 * z * m
        ):
            continue
        if any(
            b[0] < c[2] and c[0] < b[2] and b[1] < c[3] and c[1] < b[3] for c in boxes
        ):
            continue
        boxes.append(b)
        out.append((tuple(p), s, z))
    return out


order = np.argsort(-mass)
big = {int(k) for k in order[:10]}
size = [14 if int(k) in big else 11 for k in order]
span = max(np.ptp(np.array(t.land.bounds).reshape(2, 2), axis=0) * [1, 1.5]) * 1.04
labels = {
    "names": NAMES,
    "all": spaced(towns[order], [NAMES[k] for k in order], size, span),
    "region": spaced(
        towns[order], [NAMES[k] for k in order], [z + 4 for z in size], 16000
    ),
}
if fill_pkl:
    c, res = pickle.loads(fill_pkl.read_bytes())
    d = pl.read_parquet(parquet, columns=["name", "visits", "tags"])
    adult = (
        d["tags"].cast(pl.String, strict=False).str.contains("content_sex|adult")
        if d["tags"].dtype == pl.String
        else d["tags"]
        .list.eval(pl.element().str.contains("content_sex|adult"))
        .list.any()
    )
    adult = adult.fill_null(False).to_numpy()
    lots = [q for r in res for q in r["lots"] if q["row"] >= 0 and not adult[q["row"]]]
    lots.sort(key=lambda q: -d["visits"][q["row"]])
    at = np.array([q["pad"].centroid.coords[0] for q in lots])
    text = [d["name"][q["row"]][:28] for q in lots]
    for view, w, n, z in (
        ("d5km", 5000, 0, 9),
        ("d2km", 2000, 60, 9),
        ("d800m", 800, 200, 9.5),
    ):
        m = np.max(np.abs(at - c) / [w / 2, w / 3], axis=1) < 1
        k = np.flatnonzero(m)[:n]
        labels[view] = spaced(at[k], [text[i] for i in k], [z] * len(k), w, centre=c)
        if view == "d5km":
            labels[view] = spaced(
                towns[order], [NAMES[k] for k in order], [17] * 36, w, centre=c
            )
Path(src / f"{style}-labels.pkl").write_bytes(pickle.dumps(labels))
print({k: len(v) for k, v in labels.items()})
