"""One view per road style, same place and labels, for choosing between them."""

import pickle
import sys
from pathlib import Path

from mapgen.citymap import draw

base, out = sys.argv[1], Path(sys.argv[2])
labels = pickle.loads(Path(f"{base}-hybrid/hybrid-labels.pkl").read_bytes())
out.mkdir(parents=True, exist_ok=True)
for style, name in (
    ("hybrid", "A mixed"),
    ("organic", "B organic"),
    ("field", "C grid"),
):
    t, net, towns, mass = pickle.loads(Path(f"{base}-{style}/{style}.pkl").read_bytes())
    draw.draw(
        out / f"{style}.png",
        t,
        net,
        centre=(-2500, 200),
        width_m=12500,
        labels=labels["region"],
        title=name,
    )
