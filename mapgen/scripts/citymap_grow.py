"""Try growth on a finished map: last year's arrivals come again, once for each year.

    uv run python scripts/citymap_grow.py <edition dir> <worlds.parquet> <near.u32> \\
        <out dir> [years]

Each stand-in newcomer is a copy of a world made in the last year. It wants to live in
the tightest group of the worlds most like it, takes a vacant lot there, or shares the
building when none is near. The output is a fill the tile script can draw. It is for
looking at towers: the spare lots were laid out from these same arrivals, so it shows
less sharing than a real year would (``citymap_replay.py`` hides the future).
"""

import sys
from pathlib import Path

import numpy as np
import polars as pl
import shapely

from mapgen.citymap.settle import gaps, settle

src, worlds, near_f, out = map(Path, sys.argv[1:5])
years = int(sys.argv[5]) if len(sys.argv) > 5 else 1
out.mkdir(parents=True, exist_ok=True)
lots = pl.read_parquet(src / "fill/lots.parquet")
made = pl.read_parquet(worlds, columns=["created_at"])["created_at"]
made = made.to_numpy().astype("datetime64[s]")
homes = lots.filter(pl.col("row") >= 0).sort("row")
vacant = lots.filter(pl.col("kind") == "vacant")
at = shapely.get_coordinates(shapely.centroid(shapely.from_wkb(homes["pad"])))
blocks = shapely.from_wkb(pl.read_parquet(src / "fill/districts.parquet")["geom"])
single = homes.unique("pad", keep="first", maintain_order=True)
beside, on = gaps(
    shapely.from_wkb(single["pad"]), shapely.from_wkb(single["lot"]), blocks
)
infill = single[on].with_columns(
    pl.Series("pad", shapely.to_wkb(beside).tolist(), dtype=pl.Binary),
    pl.lit(-1, dtype=lots.schema["row"]).alias("row"),
    pl.lit("vacant").alias("kind"),
)
print(f"vacant lots {len(vacant)}, gaps beside houses {len(infill)}")
vacant = pl.concat([vacant, infill])
spare = shapely.get_coordinates(shapely.centroid(shapely.from_wkb(vacant["pad"])))
late = np.flatnonzero(made > np.nanmax(made) - np.timedelta64(365, "D"))
late = late[np.argsort(made[late], kind="stable")]
near = np.fromfile(near_f, "<u4").reshape(len(at), -1)[late]
p = at[near]
gap = np.sort(np.linalg.norm(p[:, :, None] - p[:, None], axis=3), axis=2)[:, :, 1:6]
host = near[np.arange(len(late)), gap.mean(2).argmin(1)].astype(int)
late, host = np.tile(late, years), np.tile(host, years)
took = settle(at[host], host, spare)
own = took >= 0
rows = pl.Series("row", late, dtype=lots.schema["row"])
moved = vacant[took[own]].with_columns(rows.filter(own), pl.lit("lot").alias("kind"))
shared = homes[host[~own]].with_columns(rows.filter(~own))
full = np.setdiff1d(np.arange(len(vacant) - len(infill)), took[own])
grown = pl.concat(
    [homes, moved, shared, vacant[full], lots.filter(pl.col("kind") == "greenspace")]
)
grown.write_parquet(out / "lots.parquet")
(out / "districts.parquet").write_bytes((src / "fill/districts.parquet").read_bytes())
_, b = np.unique(homes["pad"].to_numpy(), return_inverse=True)
n = np.bincount(b) + np.bincount(b[host[~own]], minlength=b.max() + 1)
print(
    f"newcomers {len(late)}, own lot {own.sum()}, sharing {(~own).sum()}"
    f" ({(~own).mean():.0%}) in {(n > 1).sum()} buildings; lots left {len(full)}"
)
print(
    f"biggest {n.max()}, over 5 worlds {(n > 5).sum()}, over 10 {(n > 10).sum()};"
    f" gaps used {(took >= len(vacant) - len(infill)).sum()}"
)
