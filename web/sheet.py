"""Contact sheet of a folder of screenshots: uv run --with pillow sheet.py <dir>."""

import sys
from pathlib import Path

from PIL import Image

d = Path(sys.argv[1])
ims = [Image.open(p).convert("RGB") for p in sorted(d.glob("v*.png"))]
w, h = 960, 600
o = Image.new("RGB", (2 * w + 8, (len(ims) + 1) // 2 * (h + 8)), "white")
for i, m in enumerate(ims):
    o.paste(m.resize((w, h)), (i % 2 * (w + 8), i // 2 * (h + 8)))
o.save(d / "sheet.png")
