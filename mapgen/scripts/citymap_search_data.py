"""Files the map page loads on demand: names, positions, exact nearest worlds.

All are in edition row order and only valid together: the manifest holds a hash of that
order, and the nearest lists are rebuilt whenever it changes. Nearest worlds use the
search site's method (exact cosine over the 768-d vectors), so both show the same ones.
"""

import hashlib
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import polars as pl
import shapely

M = 111319.49079327358
K = 12
PART = 200  # web/src/citymap.js has the same number
data, fill_dir, out = map(Path, sys.argv[1:4])
out.mkdir(parents=True, exist_ok=True)
d = pl.read_parquet(
    data / "public-v2.parquet", columns=["world_id", "name", "author_name", "visits"]
)
homes = pl.read_parquet(fill_dir / "lots.parquet").filter(pl.col("row") >= 0)
at = np.zeros((len(d), 2), np.float32)
pads = shapely.from_wkb(homes["pad"])
at[homes["row"].to_numpy()] = shapely.get_coordinates(shapely.centroid(pads)) / M


def dump(path: Path, value: dict) -> None:
    text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    path.write_text(text)


# search needs every name; ``p`` is popularity, enough to rank by
visits = d["visits"].fill_null(0).to_numpy()
names = d["name"].fill_null("").to_list()
rank = np.round(10 * np.log10(np.maximum(visits, 1))).astype(int).tolist()
dump(out / "names.json", {"n": names, "p": rank})
# everything else comes in parts of PART rows, so a click fetches only what it shows
(out / "parts").mkdir(exist_ok=True)
for i in range(0, len(d), PART):
    q = d[i : i + PART]
    dump(
        out / f"parts/{i // PART}.json",
        {
            "id": q["world_id"].to_list(),
            "n": names[i : i + PART],
            "a": q["author_name"].to_list(),
            "v": visits[i : i + PART].tolist(),
            "at": np.round(at[i : i + PART].astype(float), 6).tolist(),
        },
    )
vectors = data / "gemma2_full_f16.npy"
key = hashlib.sha256("\n".join(d["world_id"].to_list()).encode())
ids = pl.read_parquet(data / "ids.parquet").with_row_index("vec")
key.update(f"{ids['text_sha'].hash(0).sum()} {ids.height} {K}".encode())
manifest = {"rows": len(d), "k": K, "order": key.hexdigest()}
stamp = out / "manifest.json"
same = stamp.exists() and json.loads(stamp.read_text()) == manifest
if same and (out / "near.u32").exists():
    print("nearest worlds are current")
    sys.exit()
stamp.unlink(missing_ok=True)  # written last, so a half-made bundle has none
t0 = time.time()
row = d.select("world_id").join(ids, on="world_id", how="left", maintain_order="left")
assert row["vec"].null_count() == 0
X = np.load(vectors, mmap_mode="r")[row["vec"].to_numpy()].astype(np.float32)
X /= np.linalg.norm(X, axis=1, keepdims=True)
near = np.empty((len(X), K), np.uint32)
STEP = 256  # about 0.6 GB for each worker


def block(i):
    s = X[i : i + STEP] @ X.T
    s[np.arange(len(s)), np.arange(i, i + len(s))] = -2
    top = np.argpartition(s, -K, axis=1)[:, -K:]
    order = np.argsort(-np.take_along_axis(s, top, 1), axis=1)
    near[i : i + STEP] = np.take_along_axis(top, order, 1)


# one BLAS thread each: the partition step is as slow as the product, so split by rows
with ThreadPoolExecutor(int(sys.argv[4])) as ex:
    for n, _ in enumerate(ex.map(block, range(0, len(X), STEP)), 1):
        if n % 160 == 0:
            print(f"{n * STEP} rows {time.time() - t0:.0f}s", flush=True)
near.tofile(out / "near.u32")
stamp.write_text(json.dumps(manifest))
print(f"nearest worlds {time.time() - t0:.0f}s")
