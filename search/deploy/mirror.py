#!/usr/bin/env python3
"""Copy the public data of a deployed site into a dist directory, byte for byte, so a page change can be tried over the live index.

usage: python3 deploy/mirror.py https://worldsearch.hiina.space DIST   (after `vite build --outDir DIST`; writes DIST/data and DIST/thumbs)
Only what the page itself can ask for; rerun to resume. Fails if the site is redeployed meanwhile.
"""

import concurrent.futures as cf
import gzip
import hashlib
import json
import struct
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

base, dist = sys.argv[1].rstrip("/"), Path(sys.argv[2])


def fetch(rel: str, q: str) -> bytes:
    req = urllib.request.Request(
        f"{base}/{rel}?v={q}",
        headers={
            "User-Agent": "Mozilla/5.0 worldsearch-mirror",
            "Accept-Encoding": "identity",
        },
    )
    for t in range(5):
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                if r.headers.get("content-encoding"):
                    raise RuntimeError(
                        f"{rel}: {r.headers['content-encoding']} on the wire"
                    )
                b = r.read()
                if len(b) != int(r.headers.get("content-length") or len(b)):
                    raise OSError(f"{rel}: short read")
                if (
                    b[:15].lower() == b"<!doctype html>"
                ):  # how Pages answers for a missing file, under any content type
                    raise SystemExit(f"{rel} is not on the site")
                return b
        except (urllib.error.URLError, OSError):
            if t == 4:
                raise
            time.sleep(2**t)
    raise AssertionError


def save(rel: str, q: str, sha: str | None = None) -> int:
    p = dist / rel
    if p.exists():
        return 0
    b = fetch(rel, q)
    if sha and not hashlib.sha256(b).hexdigest().startswith(sha):
        raise RuntimeError(f"{rel}: hash differs from the manifest")
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name(p.name + ".part")
    tmp.write_bytes(b)
    tmp.rename(p)
    return len(b)


raw = fetch("data/manifest.json", str(int(time.time())))
m = json.loads(raw)
v = str(m["version"])
jobs: list[tuple[str, str, str | None]] = []
data = [
    m["core"]["file"],
    "sizelo.bin",
    "tags_rare.bin",
    "tags_all.bin",
    "tags_core.bin",
    "sim/index.json",
]
data += [f"meta/{k}.bin" for k in range(-(-m["n"] // m["metaChunk"]))]
data += [f"card/{k}.bin" for k in range(-(-m["n"] // m["cardChunk"]))]
data += [f"ids/{k:02x}.bin" for k in range(256)]
data += [f"fts/{k}.bin" for k in range(m["ftsShards"])]
data += [f"hist/{k}.bin" for k in range((m.get("history") or {}).get("shards", 0))]
data += [f"sim/{k}.bin" for k in json.loads(fetch("data/sim/index.json", v))["shards"]]
sem = json.loads(fetch("data/sem/meta.json", v))
data += [
    "sem/meta.json",
    "sem/LICENSE.txt",
    "sem/tokenizer.bin",
    "sem/scale.bin",
    "sem/vecs.bin",
]
data += [f"sem/tokens.{k}.bin" for k in range(sem["chunks"])]
th = m["thumbs"]
data.append(th["index"])
n, blobs, _, ws, bs = struct.unpack_from(
    "<5I", gzip.decompress(fetch("data/" + th["index"], v)), 4
)  # build/pack_thumbs.py
data += [f"th/w{k}.bin" for k in range(-(-n // ws))] + [
    f"th/b{k}.bin" for k in range(-(-blobs // bs))
]
jobs += [("data/" + f, v, None) for f in data]
jobs += [(f"thumbs/p-{k:03d}.bin", h, h) for k, h in enumerate(th["hashes"])]


t0 = time.time()
with cf.ThreadPoolExecutor(12) as ex:
    got = sum(ex.map(lambda j: save(*j), jobs))
    # author shards are named by the first two characters of the ids in the metadata
    au: set[str] = set()
    for p in (dist / "data/meta").glob("*.bin"):
        b = p.read_bytes()
        au |= {
            x[:2]
            for x in json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)["au"]
        }
    got += sum(ex.map(lambda a: save(f"data/authors/{a}.bin", v), sorted(au)))
if fetch("data/manifest.json", str(int(time.time()))) != raw:
    sys.exit("the site was redeployed during the copy; delete DIST/data and run again")
(dist / "data/manifest.json").write_bytes(raw)
print(
    f"{len(jobs) + len(au)} files, {got / 1e6:.0f} MB fetched in {time.time() - t0:.0f}s, data version {v}"
)
