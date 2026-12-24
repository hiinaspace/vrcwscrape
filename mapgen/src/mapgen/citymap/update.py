"""Move a finished map to a newer list of worlds without moving anyone on it.

Rows of a snapshot are in no lasting order, so worlds are matched by id, never by row.
"""

from __future__ import annotations

import numpy as np
import polars as pl
import shapely

from .settle import gaps, settle


def carry(lots: pl.DataFrame, old: pl.Series, new: pl.Series) -> pl.DataFrame:
    """The same lots under the new row numbers. The lot of a world that is gone turns
    vacant, unless others share its building."""
    for ids in (old, new):
        if ids.n_unique() != len(ids) or ids.null_count():
            raise ValueError("world ids must be unique and present")
    to = pl.DataFrame({"id": old, "row": np.arange(len(old), dtype=np.int64)}).join(
        pl.DataFrame({"id": new, "now": np.arange(len(new), dtype=np.int64)}),
        on="id",
        how="left",
    )
    homes = lots.filter(pl.col("row") >= 0).join(to.drop("id"), on="row", how="left")
    if homes["row"].n_unique() != len(old) or homes.height != len(old):
        raise ValueError("the lots do not hold each world of the edition once")
    stay = homes.filter(pl.col("now").is_not_null())
    freed = homes.filter(pl.col("now").is_null()).unique("pad", maintain_order=True)
    freed = freed.join(stay.select("pad").unique(), on="pad", how="anti")
    order = lots.columns
    return pl.concat(
        [
            stay.with_columns(row="now").select(order),
            freed.with_columns(
                row=pl.lit(-1, dtype=pl.Int64), kind=pl.lit("vacant")
            ).select(order),
            lots.filter(pl.col("row") < 0),
        ]
    )


def tightest(near: np.ndarray, at: np.ndarray) -> np.ndarray:
    """Of each newcomer's nearest worlds, the one with the most of the others around
    it on the map: where that kind of world lives, not a lone outlier."""
    p = at[near]
    d = np.linalg.norm(p[:, :, None] - p[:, None], axis=3)
    d = np.sort(d, axis=2)[:, :, 1:6]
    return near[np.arange(len(near)), d.mean(2).argmin(1)]


def welcome(
    lots: pl.DataFrame, rows: np.ndarray, near: np.ndarray, blocks: np.ndarray
) -> pl.DataFrame:
    """Give the worlds ``rows`` a home, in that order. ``near`` holds the rows of the
    worlds most like each one, all of them on the map already."""
    homes = lots.filter(pl.col("row") >= 0).sort("row")
    if not len(rows):
        return lots
    where = np.full(int(max(homes["row"].to_numpy().max(), rows.max())) + 1, -1)
    where[homes["row"].to_numpy()] = np.arange(homes.height)
    if (where[near] < 0).any():
        raise ValueError("a newcomer's neighbour is not on the map")
    at = shapely.get_coordinates(shapely.centroid(shapely.from_wkb(homes["pad"])))
    host = tightest(where[near], at)
    vacant = lots.filter(pl.col("kind") == "vacant")
    single = homes.unique("pad", keep="first", maintain_order=True)
    taken = shapely.from_wkb(pl.concat([single["pad"], vacant["pad"]]))
    beside, on = gaps(
        shapely.from_wkb(single["pad"]),
        shapely.from_wkb(single["lot"]),
        blocks,
        taken=taken,
    )
    extra = single[on].with_columns(
        pl.Series("pad", shapely.to_wkb(beside).tolist(), dtype=pl.Binary),
        row=pl.lit(-1, dtype=pl.Int64),
        kind=pl.lit("vacant"),
    )
    room = pl.concat([vacant, extra])
    spots = shapely.get_coordinates(shapely.centroid(shapely.from_wkb(room["pad"])))
    took = settle(at[host], host, spots)
    own = took >= 0
    row = pl.Series("row", rows, dtype=pl.Int64)
    left = np.setdiff1d(np.arange(vacant.height), took[own])
    return pl.concat(
        [
            homes,
            room[took[own]].with_columns(row.filter(own), kind=pl.lit("lot")),
            homes[host[~own]].with_columns(row.filter(~own)),
            vacant[left],
            lots.filter(~pl.col("kind").is_in(["lot", "vacant"]) & (pl.col("row") < 0)),
        ]
    )


def faults(
    was: pl.DataFrame, now: pl.DataFrame, old: pl.Series, new: pl.Series
) -> list[str]:
    """What an update must never do; empty when all is well."""
    out = []
    a = was.filter(pl.col("row") >= 0).select("row", "lot", "pad")
    b = now.filter(pl.col("row") >= 0).select("row", "lot", "pad")
    if sorted(b["row"].to_list()) != list(range(len(new))):
        out.append("not every world has exactly one home")
    a = a.with_columns(id=old.gather(a["row"]))
    b = b.with_columns(id=new.gather(b["row"]))
    both = a.join(b, on="id", suffix="_now")
    if both.height != len(set(old) & set(new)):
        out.append("a world that stayed was lost")
    moved = both.filter(
        (pl.col("pad") != pl.col("pad_now")) | (pl.col("lot") != pl.col("lot_now"))
    )
    if moved.height:
        out.append(f"{moved.height} worlds moved")
    pads = shapely.from_wkb(b["pad"].unique())
    i, j = shapely.STRtree(pads).query(pads, predicate="intersects")
    i, j = i[i < j], j[i < j]
    clash = shapely.area(shapely.intersection(pads[i], pads[j])) > 1.0
    if clash.any():
        out.append(f"{clash.sum()} pairs of buildings overlap")
    return out
