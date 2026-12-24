"""Give new worlds a place on a finished map without moving anyone."""

from __future__ import annotations

import numpy as np
from scipy.spatial import KDTree


def settle(
    want: np.ndarray, host: np.ndarray, lots: np.ndarray, reach: float = 150.0
) -> np.ndarray:
    """For each newcomer, in order: the index of the vacant lot it takes, or -1 when
    none is left within ``reach`` metres and it moves into its host's building.

    ``want`` is where the newcomer would like to be and ``host`` the building there; a
    newcomer whose host already took in others still tries for a lot of its own first.
    """
    if len(want) != len(host):
        raise ValueError("one host for each newcomer")
    out = np.full(len(want), -1)
    if not len(lots):
        return out
    free = np.ones(len(lots), bool)
    near = KDTree(lots).query_ball_point(want, reach, return_sorted=False)
    for i, js in enumerate(near):
        js = np.array([j for j in js if free[j]], int)
        if len(js):
            j = js[np.argmin(((lots[js] - want[i]) ** 2).sum(1))]
            out[i], free[j] = j, False
    return out
