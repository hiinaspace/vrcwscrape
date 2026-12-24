#!/usr/bin/env bash
# One weekly update, from a newer snapshot to files the page can serve.
#   scripts/citymap_weekly.sh <edition> <new data dir> <new edition> <new web dir> [workers]
# Run from mapgen/, with tippecanoe on PATH. Everything goes to new folders; put the
# map live by pointing the page at the new web dir.
set -euo pipefail
old=$1 data=$2 new=$3 web=$4
[ ! -e "$web" ] || { echo "$web exists" >&2; exit 1; }
uv run python scripts/citymap_update.py "$old" "$data" "$new"
mkdir -p "$web"
uv run python scripts/citymap_tiles.py "$new/hybrid.pkl" "$new/fill" \
  "$data/public-v2.parquet" names/citymap.json "$web/map.pmtiles"
uv run python scripts/citymap_search_data.py "$data" "$new/fill" "$web" "${5:-4}"
