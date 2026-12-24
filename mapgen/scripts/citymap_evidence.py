"""What sets each town and neighbourhood apart: the evidence its name is drawn from.

    uv run python scripts/citymap_evidence.py <edition dir> <worlds.parquet> \\
        <out.json> [neighbourhoods]

A place is the worlds nearest to its centre, within reach. A term counts once per
author, so one person's fifty copies do not name a town. Terms are author tags, words,
and for Chinese, Japanese and Korean text runs of two to four characters. They are
ranked by how much more common they are here than in the comparison group:
the whole map for a town, the surrounding town for a neighbourhood.
"""

import json
import pickle
import re
import sys
import unicodedata
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np
import polars as pl
from scipy import ndimage as ndi
from scipy.spatial import KDTree

CJK = r"\u3040-\u30ff\u3400-\u9fff\uac00-\ud7af"
STOP = frozenset(
    "the a an of to in and for my by is it on with world vrchat vrc test new ver v1 v2"  # noqa: SIM905
    " you this your are i me from at or be will can that we not as but all have so"
    " if no more up just please was worlds map made".split()
)


def terms(name, about, tags):
    out = {
        "#" + t[11:].lower().replace("_", "")
        for t in tags or []
        if t.startswith("author_tag_")
    }
    for text, mark in ((name, ""), (about, "~")):
        s = unicodedata.normalize("NFKC", text or "").lower()
        out |= {
            mark + w
            for w in re.findall(r"[^\W\d_]{3,}", re.sub(f"[{CJK}]+", " ", s))
            if w not in STOP
        }
        for run in re.findall(f"[{CJK}ー]{{2,}}", s):
            for n in (2, 3, 4):
                out |= {mark + run[i : i + n] for i in range(len(run) - n + 1)}
    return out


def script(s):
    s = unicodedata.normalize("NFKC", s or "")
    if re.search(r"[\uac00-\ud7af]", s):
        return "korean"
    if re.search(r"[\u3040-\u30ff]", s):
        return "japanese"
    if re.search(r"[\u3400-\u9fff]", s):
        return "han"
    if re.search(r"[\u0400-\u04ff]", s):
        return "cyrillic"
    return "thai" if re.search(r"[\u0e00-\u0e7f]", s) else "latin/other"


def distinctive(here, there, n_here, n_there, top):
    """Terms by how surely they are more common here (z of the log-odds)."""
    rows = []
    for w, a in here.items():
        if a < max(3, 0.01 * n_here):
            continue
        b = max(there.get(w, 0) - a, 0)
        p, q = (a + 0.5) / (n_here + 1), (b + 0.5) / (max(n_there - n_here, 1) + 1)
        z = np.log(p / q) / np.sqrt(1 / (a + 0.5) + 1 / (b + 0.5))
        rows.append((z, w, a / n_here, p / q))
    rows.sort(reverse=True)
    out, kept = [], []
    for _, w, share, lift in rows:
        bare = w.lstrip("#~")
        if lift < 1.5 or any(bare in k or k in bare for k in kept):
            continue
        kept.append(bare)
        out.append([w, round(100 * share, 1), round(lift, 1)])
        if len(out) == top:
            break
    return out


def main():
    src, worlds, out = Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3])
    many = int(sys.argv[4]) if len(sys.argv) > 4 else 400
    t, _, towns, _ = pickle.loads((src / "hybrid.pkl").read_bytes())
    xy = np.load(src / "xy.npy")
    d = pl.read_parquet(
        worlds, columns=["name", "description", "tags", "author_id", "visits"]
    )
    bag = [terms(*r) for r in d.select("name", "description", "tags").iter_rows()]
    who = d["author_id"].to_list()
    lang = np.array([script(n) for n in d["name"]])
    visits = d["visits"].fill_null(0).to_numpy()

    def count(rows):
        by = defaultdict(set)
        for r in rows:
            by[who[r]] |= bag[r]
        c = Counter()
        for s in by.values():
            c.update(s)
        return c, len(by)

    everyone = count(range(len(xy)))
    # neighbourhood centres: peaks of the density at a few hundred metres, 700 m apart
    f = ndi.gaussian_filter(np.where(t.land_mask, t.fine, 0), 180 / t.cell)
    size = 2 * int(350 / t.cell) + 1
    peak = np.argwhere((f == ndi.maximum_filter(f, size=size)) & (f > 0))
    peak = peak[np.argsort(-f[tuple(peak.T)])][:many]
    hoods = t.to_world(peak)
    places = []
    town_of = KDTree(towns).query(xy)[1]
    for kind, centres, reach in (("town", towns, 2500.0), ("hood", hoods, 450.0)):
        dist, near = KDTree(centres).query(xy)
        for k, c in enumerate(centres):
            rows = np.flatnonzero((near == k) & (dist < reach))
            if len(rows) < 60:
                continue
            mine = count(rows)
            rec = {"kind": kind, "k": k, "at": [round(float(v)) for v in c]}
            rec |= {"worlds": len(rows), "authors": mine[1]}
            base = everyone
            if kind == "hood":
                rec["town"] = int(np.bincount(town_of[rows]).argmax())
                base = count(np.flatnonzero(town_of == rec["town"]))
                rec["beside_town"] = distinctive(mine[0], base[0], mine[1], base[1], 10)
            rec["terms"] = distinctive(
                mine[0], everyone[0], mine[1], everyone[1], 24 if kind == "town" else 10
            )
            names, freq = np.unique(lang[rows], return_counts=True)
            rec["scripts"] = {
                str(a): round(100 * b / len(rows))
                for a, b in zip(names, freq, strict=True)
                if b / len(rows) > 0.04
            }
            best = rows[np.argsort(-visits[rows])]
            rec["top"] = [
                d["name"][int(r)] for r in best[: 10 if kind == "town" else 6]
            ]
            places.append(rec)
    out.write_text(json.dumps(places, ensure_ascii=False, indent=1))
    print(Counter(p["kind"] for p in places))


if __name__ == "__main__":
    main()
