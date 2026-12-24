"""A map update keeps everyone where they are."""

import numpy as np
import polars as pl
import pytest
import shapely

from mapgen.citymap.update import carry, faults, welcome

BLOCK = np.array([shapely.box(-200, 0, 400, 100)], object)


def town(homes, vacant=()):
    """Lots 40 m wide along a street; ``homes`` maps a row to its lot number."""
    rows = [(r, "lot", k) for r, k in homes.items()] + [
        (-1, "vacant", k) for k in vacant
    ]
    lot = [shapely.box(40 * k, 0, 40 * k + 18, 60) for _, _, k in rows]
    pad = [shapely.box(40 * k + 4, 4, 40 * k + 14, 14) for _, _, k in rows]
    return pl.DataFrame(
        {
            "cell": [0] * len(rows),
            "row": [r for r, _, _ in rows],
            "kind": [k for _, k, _ in rows],
            "lot": shapely.to_wkb(lot).tolist(),
            "pad": shapely.to_wkb(pad).tolist(),
        },
        schema_overrides={"row": pl.Int64},
    )


def pad_of(lots, row):
    return lots.filter(pl.col("row") == row)["pad"].item()


def test_rows_follow_ids_when_the_snapshot_is_reordered():
    was = town({0: 0, 1: 1, 2: 2})
    old, new = pl.Series(["a", "b", "c"]), pl.Series(["c", "a", "b"])
    now = carry(was, old, new)
    for i, w in enumerate(new):
        assert pad_of(now, i) == pad_of(was, old.to_list().index(w))
    assert faults(was, now, old, new) == []


def test_a_lot_is_freed_only_when_its_building_is_empty():
    was = town({0: 0, 1: 0, 2: 1})  # a and b share
    old = pl.Series(["a", "b", "c"])
    now = carry(was, old, pl.Series(["b", "c"]))
    assert (now["kind"] == "vacant").sum() == 0
    now = carry(was, old, pl.Series(["c"]))
    assert (now["kind"] == "vacant").sum() == 1  # one lot, not one for each of them


def test_newcomers_take_the_free_lot_then_share():
    was = town({0: 0, 1: 1, 2: 2, 3: 4, 4: 5, 5: 6}, vacant=[3])
    old = pl.Series(list("abcdef"))
    new = pl.Series(list("xyabcdef"))
    near = np.tile(np.arange(2, 8), (2, 1))
    now = welcome(carry(was, old, new), np.array([0, 1]), near, BLOCK)
    assert faults(was, now, old, new) == []
    assert (now["kind"] == "vacant").sum() == 0
    assert now.filter(pl.col("row") >= 0)["pad"].n_unique() == 7


def test_moves_and_losses_are_reported():
    was = town({0: 0, 1: 1})
    ids = pl.Series(["a", "b"])
    assert "2 worlds moved" in faults(was, town({0: 1, 1: 0}), ids, ids)
    assert faults(was, town({0: 0}), ids, ids)


def test_bad_ids_are_refused():
    with pytest.raises(ValueError, match="unique"):
        carry(town({0: 0, 1: 1}), pl.Series(["a", "a"]), pl.Series(["a"]))
    with pytest.raises(ValueError, match="each world"):
        carry(town({0: 0}), pl.Series(["a", "b"]), pl.Series(["a"]))
