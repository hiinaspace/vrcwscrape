"""Can one layout stay fixed for a year? Replay a year's new worlds onto a map that
was fitted without them.

    uv run python scripts/citymap_replay.py <data dir> <old rows.npy> <map dir> [cutoff]

Worlds are in edition row order. Each week's arrivals look up their nearest worlds
among those already on the map, pick the densest group of them, and take the closest
vacant lot.
Vacant lots are laid beside existing worlds, shared out over road cells by a policy.
Occupied lots never move. Limits: only worlds that still exist are in the data, so lots
freed by delisted worlds are not counted (the real map has more room than this), and a
lot is a point next to an existing world, not a drawn parcel.
"""

import datetime as dt
import pickle
import sys
import time
from pathlib import Path

import numpy as np
import polars as pl
import shapely
from scipy.spatial import KDTree

from mapgen.citymap import fill

data, old_f, map_dir = map(Path, sys.argv[1:4])
CUT = dt.datetime.fromisoformat(sys.argv[4] if len(sys.argv) > 4 else "2025-12-23")
t0 = time.time()


def tick(*a):
    print(f"{time.time() - t0:6.1f}s", *a, flush=True)


ids = pl.read_parquet("editions/2026-12-23-localmap.parquet").select(
    "world_id", "x", "y"
)
row = ids.join(
    pl.read_parquet(data / "ids.parquet").with_row_index("vec"),
    on="world_id",
    how="left",
    maintain_order="left",
).join(
    pl.read_parquet(data / "public-v2.parquet", columns=["world_id", "created_at"]),
    on="world_id",
    how="left",
    maintain_order="left",
)
X = np.load(data / "gemma2_full_f16.npy", mmap_mode="r")[row["vec"].to_numpy()]
X = X.astype(np.float32)
X /= np.linalg.norm(X, axis=1, keepdims=True)
made = row["created_at"].to_numpy().astype("datetime64[s]")
old = np.load(old_f)
new = np.setdiff1d(np.arange(len(X)), old)
new = new[np.argsort(made[new], kind="stable")]
week = ((made[new] - np.datetime64(CUT)) / np.timedelta64(7, "D")).astype(int)
tick("worlds", len(old), "arrivals", len(new), "weeks", week.max() + 1)

# the frozen map: built by citymap_candidates.py from the older worlds only
xy = np.load(map_dir / "xy.npy")
t, net, *_ = pickle.loads((map_dir / "hybrid.pkl").read_bytes())
cs = fill.cells(t, net)
cell = np.zeros(len(xy), int)
a, b = shapely.STRtree(cs).query_nearest(shapely.points(xy), all_matches=False)
cell[a] = b
have = np.bincount(cell, minlength=len(cs))
last = made[old] >= np.datetime64(CUT) - np.timedelta64(365, "D")
recent = np.bincount(cell[last], minlength=len(cs))
tick("frozen map: cells", len(cs), "arrivals the year before", last.sum())

# exact nearest worlds for every arrival, among the old ones and earlier arrivals
K = 20
near = np.empty((len(new), 2 * K), np.int64)  # edition rows, best first
sims = np.empty((len(new), 2 * K), np.float32)
for i in range(0, len(new), 1024):
    q = X[new[i : i + 1024]]
    s = q @ X[old].T
    top = np.argpartition(-s, K, axis=1)[:, :K]
    s2 = q @ X[new].T
    s2[week[None, :] >= week[i : i + 1024, None]] = -2  # only weeks already placed
    top2 = np.argpartition(-s2, K, axis=1)[:, :K]
    ids_ = np.hstack([old[top], new[top2]])
    v = np.hstack([np.take_along_axis(s, top, 1), np.take_along_axis(s2, top2, 1)])
    o = np.argsort(-v, axis=1)
    near[i : i + 1024] = np.take_along_axis(ids_, o, 1)
    sims[i : i + 1024] = np.take_along_axis(v, o, 1)
near, sims = near[:, :K], sims[:, :K]
tick("nearest worlds")

rng = np.random.default_rng(0)


def spare_lots(per_cell):
    """Vacant lots beside existing worlds of each cell."""
    out = []
    by = np.argsort(cell, kind="stable")
    at = np.searchsorted(cell[by], np.arange(len(cs) + 1))
    for c, k in enumerate(per_cell):
        if k and at[c + 1] > at[c]:
            out.append(xy[rng.choice(by[at[c] : at[c + 1]], int(k))])
    p = np.vstack(out)
    return p + rng.normal(0, 15, p.shape)


def replay(lots, share=np.inf):
    """Place every arrival week by week; returns positions, anchors and worlds per
    building. With no vacant lot within ``share`` metres it moves into the building of
    its closest neighbour there."""
    home = np.arange(len(X))
    crowd = np.ones(len(X), int)
    pos = np.full((len(X), 2), np.nan)
    pos[old] = xy
    anchor = np.empty((len(new), 2))
    free = np.ones(len(lots), bool)
    tree, stale = KDTree(lots), 0
    live = np.arange(len(lots))
    for i, r in enumerate(new):
        p = pos[near[i]]
        d = np.sort(np.linalg.norm(p[:, None] - p[None], axis=2), axis=1)[:, :8].mean(1)
        host = near[i][np.argmin(d)]
        anchor[i] = pos[host]
        if stale > 0.1 * len(live):  # rebuild once a tenth of the tree is used up
            live = np.flatnonzero(free)
            tree, stale = KDTree(lots[live]), 0
        k = 16
        while True:
            _, j = tree.query(anchor[i], k=min(k, len(live)))
            ok = live[j][free[live[j]]]
            if len(ok):
                break
            k *= 4
        if np.hypot(*(lots[ok[0]] - anchor[i])) > share:
            home[r] = home[host]
            crowd[home[r]] += 1
            crowd[r] = 0
            pos[r] = pos[host]
            continue
        free[ok[0]] = False
        stale += 1
        pos[r] = lots[ok[0]]
    return pos, anchor, crowd


def like(pos, rows, among):
    """Mean cosine of a world to the 20 worlds around it on the map."""
    tr = KDTree(pos[among])
    n = among[tr.query(pos[rows], k=21)[1]]
    s = np.einsum("ij,ikj->ik", X[rows], X[n])
    s[n == rows[:, None]] = np.nan
    return np.nanmean(s, axis=1)


everyone = np.arange(len(X))
pick = rng.choice(len(new), 4000, replace=False)
fresh = ids.select("x", "y").to_numpy()
ref = like(fresh, new[pick], everyone)
settled = rng.choice(old, 4000, replace=False)
ref_old = like(fresh, settled, everyone)
tick(f"full refit: arrivals {ref.mean():.3f}, older worlds {ref_old.mean():.3f}")
print(f"best possible (true nearest 20): {sims[pick].mean():.3f}")

need = len(new)
by_year = recent / recent.sum() * len(old)
none = np.inf
plans = {
    "even 60%": (np.round(have * 0.60), none),
    "by last year, 30%": (np.round(0.05 * have + by_year * 0.25), none),
    "by last year, 60%": (np.round(0.10 * have + by_year * 0.50), none),
    "10%, then share": (np.round(0.02 * have + by_year * 0.08), 150.0),
    "20%, then share": (np.round(0.04 * have + by_year * 0.16), 150.0),
    "30%, then share": (np.round(0.05 * have + by_year * 0.25), 150.0),
}
for name, (per, near_m) in plans.items():
    lots = spare_lots(per.astype(int))
    if near_m == none and len(lots) < need:
        print(name, "too few lots", len(lots), "for", need)
        continue
    pos, anchor, crowd = replay(lots, near_m)
    move = np.linalg.norm(pos[new] - anchor, axis=1)
    q = like(pos, new[pick], everyone)
    o = like(pos, settled, everyone)
    late = move[week >= week.max() - 8]
    tick(
        f"{name}: lots {len(lots)}, arrivals {q.mean():.3f} (worst tenth"
        f" {np.percentile(q, 10):.3f}, refit {np.percentile(ref, 10):.3f}), older"
        f" {o.mean():.3f}; from anchor p50/90/99"
        f" {np.percentile(move, [50, 90, 99]).round()} m, over 500 m"
        f" {(move > 500).mean():.1%}, last 8 weeks {(late > 500).mean():.1%};"
        f" sharing {(crowd[new] == 0).mean():.1%} in {(crowd > 1).sum()} buildings,"
        f" biggest {crowd.max()}, over 10 worlds {(crowd > 10).sum()}"
    )
