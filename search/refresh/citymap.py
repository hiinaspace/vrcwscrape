"""The city map in the weekly refresh: bring last week's map up to date with this week's worlds (stdlib only; the work runs in ../map's venv).

STATE/map/<data version>/ is an edition: where every world of that build lives, plus the land and roads, which never change. A run starts from the
edition of the build that is live, so worlds people have already seen on the map stay where they are, and a build that was never deployed leaves
nothing behind that matters. The new edition is stored before the deploy: if the deploy then fails, the next run still starts from the live one.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Callable

SEARCH = Path(__file__).resolve().parents[1]
MAPGEN = SEARCH.parent / "mapgen"
KEEP = 4


def editions(state: Path) -> list[int]:
    return sorted(int(p.name) for p in (state / "map").glob("*") if p.name.isdigit())


def start_from(state: Path, live: int) -> Path:
    """the live build's edition; if a deploy without a map came between, the newest one before it"""
    known = [v for v in editions(state) if v <= live]
    if not known:
        raise RuntimeError(
            f"no city map edition at or before the live version {live} in {state / 'map'} (see deploy/README.md)"
        )
    return state / "map" / str(known[-1])


def update(
    py: Callable,
    old: Path,
    data: Path,
    order: Path,
    version: int,
    work: Path,
    out: Path,
) -> Path:
    """Write the site's map files to `out` and return the new edition. `data` holds public-v2.parquet, ids.parquet and gemma2_full_f16.npy."""
    new, tiles = work / "edition", work / "tiles"
    tiles.mkdir(parents=True)
    env = {"PYTHONPATH": str(MAPGEN / "src")}
    # a week brings about 2% new worlds; the wider limit lets a run catch up after a few missed weeks
    py(
        [
            str(MAPGEN / "scripts/citymap_update.py"),
            str(old),
            str(data),
            str(new),
            "--most-new",
            "0.15",
        ],
        env=env,
    )
    py(
        [
            str(MAPGEN / "scripts/citymap_tiles.py"),
            str(new / "hybrid.pkl"),
            str(new / "fill"),
            str(data / "public-v2.parquet"),
            str(MAPGEN / "names/citymap.json"),
            str(tiles / "city.pmtiles"),
            str(order),
            str(version),
        ],
        env=env,
    )
    shutil.rmtree(out, ignore_errors=True)
    shutil.copytree(tiles, out)
    return new


def store(state: Path, edition: Path, version: int, live: int) -> None:
    """Keep the edition under its version, and drop old ones, never the live build's or a later one."""
    home = state / "map"
    part = home / f"{version}.part"
    shutil.rmtree(part, ignore_errors=True)
    shutil.copytree(edition, part)
    shutil.rmtree(home / str(version), ignore_errors=True)
    part.rename(home / str(version))
    base = int(start_from(state, live).name)
    for v in editions(state)[:-KEEP]:
        if v < base:
            shutil.rmtree(home / str(v))
