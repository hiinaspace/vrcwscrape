"""Project world vectors to the plane: PCA to 100 dimensions, then LocalMAP.

    uv run --with pacmap python scripts/citymap_layout.py <pca100.npy> <out.npy>

The seed is fixed; a layout is an edition's one irreplaceable input, so save the output.
"""

import sys
import time

import numpy as np
import pacmap

t = time.time()
X = np.load(sys.argv[1])
fit = pacmap.LocalMAP(n_neighbors=15, apply_pca=False, random_state=0, verbose=True)
Y = fit.fit_transform(X, init="pca")
np.save(sys.argv[2], Y.astype(np.float32))
print(Y.shape, round(time.time() - t), "s")
