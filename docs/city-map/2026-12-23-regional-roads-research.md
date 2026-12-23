# Regional roads and cartography for the synthetic city map

Research round, 2026-12-23. Public web plus two source clones. Scale/runtime statements marked *(estimate)* are mine and unmeasured.

## Recommendation

**Route every regional road on one shared planar mesh, tier by tier, then smooth whole strokes.**

1. **Settlements, not raw peaks.** Merge density peaks closer than the target spacing; rank by mass into 2-3 tiers. Do not cut cores out of the road layer.
2. **Mesh.** Poisson-disk samples plus Delaunay, about 20-50k nodes. A path is a set of mesh edges, so two roads on the same corridor are the *same* edges, and nothing crosses without a node. Routing state includes heading, to price turns.
3. **Cost.** `length × terrain/density factor × turn factor`, a discount on edges already built, and a penalty halo beside (not on) built roads. This is Galin's control function ([2011](https://www.cs.purdue.edu/homes/bbenes/papers/Galin11CGF.pdf)), applied during routing instead of as a later Fréchet merge. Motorways pay to enter dense cells; primaries and secondaries pass *through* centres.
4. **Which pairs get a road.** Take Delaunay neighbours in gravity order (`m_i·m_j/d^p`); add a road only if the built network's detour exceeds about 1.3-1.5× a fresh route. This detour (greedy-spanner) test is my synthesis, not a published road method. The simpler published filter is a proximity graph: β-skeleton with β 1.2-1.4 ([Maniadakis & Varoutas](https://cgi.di.uoa.gr/~dm/papers/B1.pdf)) or Galin's γ-neighbourhood.
5. **Cleanup.** Tier = max of the users of an edge. Collapse thin faces (area/perimeter below a width): these are the braids.
6. **Geometry.** Build good-continuation strokes ([Thomson](https://spacesyntax.net/symposia-archive/SSS4/fullpapers/50Thomsonfpaper.pdf)), smooth each with junctions pinned, enforce a per-class minimum radius, then re-test planarity and back off where it fails.
7. **Secondary infill.** Inside faces still larger than the spacing target, run the existing field-guided splitter at a coarse size, aligned to the bounding primaries.

**Runner-up:** tensor-field major/minor tracing ([Chen 2008](https://www.sci.utah.edu/~chengu/street_sig08/street_sig08.pdf), [MapGenerator](https://github.com/ProbableTrain/MapGenerator)). Smooth and fast, but no demand-based hierarchy and no connectivity guarantee.

On the three symptoms: jaggedness is what 4/8-connected grid search produces (Galin [2010](https://perso.liris.cnrs.fr/egalin/Articles/2010-roads.pdf) widens the neighbour mask to k=5 for this reason); doubling comes from routing pairs independently; rings come from treating a core as an obstacle whose boundary becomes road ([repo plan](../macro-roads-nuclei-plan.md)). Do not replace core rings with radial tensor elements: a radial element's major streamlines *are circles* and its minor ones spokes ([Chen 2008](https://www.sci.utah.edu/~chengu/street_sig08/street_sig08.pdf)).

## Q1. Road hierarchy methods

| Method | Input → output | Reported failure modes / limits | ~5000 blocks in minutes? | Planar / not doubled / smooth? |
|---|---|---|---|---|
| Galin hierarchical [2011](https://www.cs.purdue.edu/homes/bbenes/papers/Galin11CGF.pdf) | cities with 3 sizes, terrain → highway/major/minor graph | naive O(n³), needs 20-nearest pruning; merge is post hoc; urbanised areas diverge from reality; no city streets, no non-planar highway rings | yes: 89-147 s for 50-321 settlements (C++, 256² grid; 625 s at 512²) | merging reduces doubling, no guarantee; smoothness from cost |
| Galin single road [2010](https://perso.liris.cnrs.fr/egalin/Articles/2010-roads.pdf) | anisotropic cost → one path | grid direction limit; cost O(k²) | per road, yes | smooth with heading state; nothing about networks |
| Parish & Müller [2001](https://people.eecs.berkeley.edu/~sequin/CS285/PAPERS/Parish_Muller01.pdf) | density, water, pattern maps → grown highways and streets | [Galin's critique](https://www.cs.purdue.edu/homes/bbenes/papers/Galin11CGF.pdf): low controllability, much editing; straight segments smoothed afterwards | yes (roadmap in seconds) | planar by snapping; near-parallels possible; smoothing is separate |
| Weber 4D cities [2009](https://diglib.eg.org/handle/10.2312/CGF.v28i2pp481-492) | land value, traffic → growing streets and parcels | full text not obtained | abstract: ~1 s per step | unverified |
| Tensor field [Chen 2008](https://www.sci.utah.edu/~chengu/street_sig08/street_sig08.pdf) | field + density → major then minor hyperstreamlines | independent tracing leaves disconnected streets; single spatial resolution | yes | evenly spaced by `dsep` within one family and smooth; planarity comes from graph extraction |
| Barthélemy-Flammini [2008](https://arxiv.org/pdf/0708.4360) | random centres → locally optimal growth | a statistical model; no road classes | plausible *(estimate)* | planar, not styled for hierarchy |
| Courtat [2010](https://arxiv.org/abs/1010.1762) | rules for division/extension → street pattern | morphology study, not a control-friendly generator | unverified | planar by construction of the model; smoothness not a goal |
| Louf-Jensen-Barthélemy cost/benefit [2013](https://www.pnas.org/doi/full/10.1073/pnas.1222441110) | cities with sizes → greedy links, hierarchy emerges | about emergence, not geometry *(read only in part)* | yes *(estimate)* | no geometry guarantees |
| Proximity graphs (Delaunay, Gabriel, RNG, β) | points → edges | [Tokyo agreement only 0.61-0.69](http://www.geocomputation.org/2011/papers/osaragi.pdf); graph statistics fit at β≈1.4 within ~8% but on [street networks](https://cgi.di.uoa.gr/~dm/papers/B1.pdf), not intercity | trivially | planar for β≥1 with straight edges; lost once edges are least-cost paths |
| Conditional diffusion [Gu 2024](https://www.mdpi.com/2220-9964/13/6/203) | land use, elevation, **intersections** → raster, vectorised | 1 km tiles, 128 px; suburbs worst; needs intersections as input | no | no |
| Latent diffusion [IJCAI 2025](https://ijcai.org/proceedings/2025/0702.pdf) | GPS trajectories → road map | map reconstruction, not synthesis from density | n/a | no |
| [DRoLaS 2025](https://doi.org/10.1145/3731715.3733316), [SCOPE 2026](https://doi.org/10.1109/ijcnn69854.2026.11728797), [constraint-first hybrid 2026](https://doi.org/10.1109/access.2026.3716667) | coarse-to-fine generative | **snippet only** | unverified | unverified |

No learned method I opened takes "density field → tiered, planar, regional vector network". I would not spend time there.

### Mined from ProbableTrain/MapGenerator
[`src/ts/impl/streamlines.ts`](https://github.com/ProbableTrain/MapGenerator/blob/master/src/ts/impl/streamlines.ts), [`graph.ts`](https://github.com/ProbableTrain/MapGenerator/blob/master/src/ts/impl/graph.ts):
- Integrate both directions from a seed at once, so near-closed loops meet (`dcirclejoin`).
- Stop a line once it turns more than 180° (`streamlineTurned`), against spirals.
- `dtest < dsep`: seeds are spaced wider than the distance at which a growing line stops.
- Dangling ends need a second pass (`joinDanglingStreamlines`: look ahead `dlookahead`, within `joinangle`, then overshoot slightly so the intersection finder registers it). The code comments `joinangle: 0.1` as "approx 30deg"; 0.1 rad is 5.7°.
- A `TODO` says simplification destroys intersection points and is "the primary reason polygons aren't found". **Simplify per edge between junctions, never per raw polyline.**
- The three tiers are just three `dsep` values (400/100/20) with separate parameters ([`main_gui.ts`](https://github.com/ProbableTrain/MapGenerator/blob/master/src/ts/ui/main_gui.ts)).
- Open issues: [join during integration](https://github.com/ProbableTrain/MapGenerator/issues/11), [blocks still not found](https://github.com/ProbableTrain/MapGenerator/issues/10), [polygons may contain loops](https://github.com/ProbableTrain/MapGenerator/issues/14). The repo has no road tests.

### Cautions about the recommendation
- Proximity and cost methods reproduce graph statistics better than actual edges ([Tokyo](http://www.geocomputation.org/2011/papers/osaragi.pdf)). Real redundancy is historical and political; Galin reports mismatches on urbanised coasts of Corsica that needed hand waypoints.
- A reuse discount alone can still leave parallel roads; the halo and thin-face collapse are needed, and need tests.
- Mesh paths zigzag at mesh scale, so smoothing is mandatory and can create crossings.
- Runtime: heading-state Dijkstra in pure Python over 50k nodes for hundreds of pairs could take many minutes *(estimate)*; use a compiled graph library.
- The repo budgets about [10 km of extent](../macro-roads-nuclei-plan.md). Real median motorway spacing below is 5-12 km, so realism means **one or two motorways**, not a web of them.

## Q2. Numbers for tests

### My OSM measurements
Overpass, 2026-12-23, four bounding boxes about 45 km north-south and 35-45 km east-west: Columbus `39.80,-83.25,40.20,-82.75`; Toulouse `43.40,1.19,43.80,1.69`; Leeds `53.60,-1.92,54.00,-1.32`; Leipzig `51.14,12.07,51.54,12.67`. Data © [OpenStreetMap](https://www.openstreetmap.org/copyright), via [Overpass](https://wiki.openstreetmap.org/wiki/Overpass_API). Spacing = gaps between crossings along N-S and E-W transects every 500 m, crossings within 80 m merged. Junctions clustered at 60 m, arms within 25° merged; motorways excluded from junction rows. Turning is sampled every 100 m. These are tolerance ranges, not constants.

| Metric | Columbus | Toulouse | Leeds | Leipzig |
|---|---|---|---|---|
| Length share % motorway / trunk / primary / secondary / tertiary (one-ways halved) | 2.9 / 0.8 / 5.8 / 8.6 / 9.5 | 2.1 / 0.6 / 3.8 / 7.8 / 18.2 | 1.5 / 4.4 / 5.4 / 4.0 / 14.7 | 3.2 / 0.6 / 6.0 / 13.3 / 15.7 |
| Same, unclassified+residential+living | 72 | 68 | 70 | 61 |
| Median spacing km, motorway+ | 5.8 | 9.0 | 4.8 | 11.7 |
| Median spacing, primary and above (whole / central 12 km) | 2.2 / 1.2 | 2.3 / 1.5 | 1.8 / 1.25 | 4.5 / 3.1 |
| Median spacing, secondary and above | 1.3 / 0.96 | 1.7 / 1.0 | 1.4 / 1.0 | 2.0 / 0.93 |
| Turning °/km motorway / primary / secondary / tertiary | 17 / 25 / 35 / 53 | 21 / 45 / 64 / 107 | 32 / 71 / 93 / 107 | 12 / 50 / 68 / 84 |
| p99 heading change per 100 m, primary / secondary | 24° / 34° | 35° / 51° | 47° / 55° | 41° / 60° |
| Median circuity between junctions, motorway / primary / secondary | 1.08 / 1.01 / 1.01 | 1.06 / 1.02 / 1.03 | 1.13 / 1.04 / 1.06 | 1.07 / 1.04 / 1.04 |
| Junction degree 3 / 4 / 5+ %, primary to tertiary | 62 / 38 / 0.4 | 79 / 19 / 1.7 | 81 / 17 / 2.0 | 77 / 23 / 0.3 |
| Median smallest angle at 4-way | 83° | 67° | 62° | 71° |
| T junction, through-road bend p50 / p90 | 1° / 16° | 12° / 36° | 10° / 32° | 8° / 30° |

Suggested gates: no parallel pair of regional edges closer than 150 m for more than 200 m; 5+ junctions under 3%; 3-way 60-80%; secondary p99 bend under 60° per 100 m; primary circuity median under 1.1.

### Published
| Metric | Value | Source |
|---|---|---|
| City street circuity, mean | Europe 1.061, US/Canada 1.043 | [Boeing 2019](https://arxiv.org/pdf/1808.00600), Table 2 |
| Mean node degree | Europe 2.81, US/Canada 3.09 | same |
| Dead-end / 4-way share (all streets) | Europe 0.17 / 0.17; US/Canada 0.12 / 0.33 | same |
| Median street segment | Europe 79 m, US/Canada 99 m | same |
| Urban mileage share | Interstate 1-3%, other principal 4-9%, minor arterial 7-14%, collectors 3-16% each, local 62-74% | FHWA ranges as reproduced by [Alaska DOT](https://dot.alaska.gov/dmio/tarp/pub/Criteria-for-Functional-Classification-of-Alaska-Roadways-020325.pdf), §2.3 |
| Urban VMT share | Interstate 17-31%, local 9-25% | same |
| Block area | heavy tail P(A) ~ A^-2; counts dominated by 10³-10⁵ m² | [Louf & Barthelemy](https://arxiv.org/pdf/1410.2094) |
| Block shape | Φ = area / circumscribed-circle area; grid cities show sharp peaks (Manhattan ~0.3 and ~0.5) | same |

Compare the **distribution** of Φ and area, not means ([Louf & Barthelemy](https://arxiv.org/pdf/1410.2094) argue the joint distribution is the fingerprint). For network sprawl measures see [Barrington-Leigh & Millard-Ball](https://journals.plos.org/plosone/article?id=10.1371%2Fjournal.pone.0223078).

## Q3. Generalization by zoom

| Class | [OSM Carto](https://github.com/gravitystorm/openstreetmap-carto/blob/master/line-widths.yaml) first z; width px at z12 / 15 / 17 | [Protomaps](https://github.com/protomaps/basemaps/blob/main/tiles/src/main/java/com/protomaps/basemap/layers/Roads.java) minzoom | [OpenMapTiles](https://github.com/openmaptiles/openmaptiles/blob/master/layers/transportation/update_transportation_merge.sql) |
|---|---|---|---|
| motorway | z6 (0.4 px); 3.5 / 10 / 18 | 3 | earliest |
| trunk | z6; 3.5 / 10 / 18 | 6 | with motorway to z7 |
| primary | z8; 3.5 / 10 / 18 | 7 | from z8 |
| secondary | z9; 3.5 / 9 / 18 | 9 | from z9-10 |
| tertiary | z10; 2.5 / 9 / 18 | 9 | from z11 |
| residential | z12; 0.5 / 5 / 12 | 12 | z13+ |

- Widths are **total including casing**. Casings begin at z12: motorway 0.5 px (z12), 0.7 (z15), 1 (z17). Below z12, roads are single coloured strokes ([`roads.mss`](https://github.com/gravitystorm/openstreetmap-carto/blob/master/style/roads.mss)).
- [OpenMapTiles](https://github.com/openmaptiles/openmaptiles/blob/master/layers/transportation/update_transportation_merge.sql) merges segments, drops short pieces (50 m to 1 km by zoom), and relabels short trunk stubs as motorway at low zoom so motorways don't break. Protomaps merges lines, drops those under 0.5 px, simplifies at 0.1 px and collapses link ramps below z12. **Copy all of this.**
- **Strokes.** Join arcs at each node by least deflection (and same name/class), rank by length × class, then repair connectivity ([Thomson](https://spacesyntax.net/symposia-archive/SSS4/fullpapers/50Thomsonfpaper.pdf); [Thomson & Brooks](https://www.geog.leeds.ac.uk/groups/geocomp/2000/GC029/Gc029.htm)). Select whole strokes, never segments.
- **Why far zooms look right** (my synthesis of the above): few long continuous lines, no dangling pieces, width shrinking more slowly than scale, and class colour doing the work casings do close up.
- **Landuse, water, places.** OSM Carto gates polygons and their labels by on-screen pixel area, not by zoom alone (`way_pixels`); large-area labels also *disappear* when the area grows too big on screen. Place labels go by population and rank; suburbs and villages arrive at z12 and leave at z17 ([`placenames.mss`](https://github.com/gravitystorm/openstreetmap-carto/blob/master/style/placenames.mss), [`project.mml`](https://github.com/gravitystorm/openstreetmap-carto/blob/master/project.mml)).
- **Google.** I found no published zoom table. [O'Beirne](https://www.justinobeirne.com/cartography-comparison-summary) reports Google leans to road labels and Apple to city labels.

## Q4. Labels

- MapLibre places labels at runtime by collision; `symbol-sort-key` sets priority (lower wins). `text-variable-anchor` requires point placement; line labels get `text-max-angle` (default 45°) and `symbol-spacing` (default 250 px) ([style spec](https://maplibre.org/maplibre-style-spec/layers/)).
- Gaps: no alternate anchors for line labels ([#1127](https://github.com/maplibre/maplibre-gl-js/issues/1127)); collision boxes too small with interpolated `text-size` ([#5677](https://github.com/maplibre/maplibre-gl-js/issues/5677), fix [PR #8917](https://github.com/maplibre/maplibre-gl-js/pull/8917) unmerged when checked). Placement is recomputed as the view changes, with fades and a cross-tile index ([source](https://github.com/maplibre/maplibre-gl-js/blob/main/src/symbol/placement.ts)), so nothing promises that a label stays once shown.
- **Consistency** means: no label vanishes while zooming in, none jumps. Model each label as active over a zoom interval; maximising this is NP-hard with constant-factor approximations ([Been et al.](https://www1.pub.informatik.uni-wuerzburg.de/pub/wolff/pub/bnpw-oarcd-10.pdf)).
- **Do:** compute `minzoom` (and `maxzoom` for area names) offline with a greedy priority placement over fixed boxes, ship it as a feature property, filter on it, and leave runtime collision as a safety net. anvaka does the light version: `symbolzoom <= zoom + 4` plus `symbol-sort-key` ([`createMap.js`](https://github.com/anvaka/map-of-github/blob/main/src/lib/createMap.js)).
- **Area labels:** anchor at the pole of inaccessibility or the density peak, fixed across zooms *(my recommendation)*.
- **Road names:** name one stroke, not each segment. Smoothed strokes also pass `text-max-angle`, which jagged paths will not.

## Q5. Maps of large corpora

| System | Hierarchy and labels | Tiles | New documents |
|---|---|---|---|
| [DataMapPlot](https://datamapplot.readthedocs.io/en/latest/interactive_intro.html) + [Toponymy](https://github.com/TutteInstitute/toponymy) | layered clusters, LLM names per layer, finer labels on zoom; Toponymy calls itself beta | not covered | not covered |
| [Nomic Atlas](https://docs.nomic.ai/atlas/datasets/data-maps) | automatic hierarchical topics | not stated | rebuilds the map |
| [WizMap](https://arxiv.org/pdf/2306.09328) | quadtree aggregation, keyword summaries per node | quadtree | not addressed in what I read |
| [map-of-github](https://github.com/anvaka/map-of-github) | Leiden "countries", force layout per cluster and globally, LLM names with duplicates rejected | GeoJSON → tippecanoe → MapLibre | [author: rebuild ruins the map; augmenting countries keeps the mental map](https://github.com/anvaka/map-of-github/issues/16) |
| [map-of-reddit](https://github.com/anvaka/map-of-reddit) | graph clusters; hand-editable data | custom WebGL/SVG | snapshot |
| [OpenSyllabus Galaxy](https://blog.opensyllabus.org/galaxy-v2) | largest visible works labelled | 500k points up front, rest queried by bbox | not addressed |
| [Cartolabe](https://arxiv.org/pdf/2003.00975) | clusters and entities labelled, density background | tiles | UMAP model learned on a 20% sample projects the rest |
| [latent-scope](https://github.com/enjalot/latent-scope) | one LLM label set per run | none mentioned | versioned runs; no add-rows path documented |

Parts from map-of-github's [issue tracker](https://github.com/anvaka/map-of-github/issues): users report misfiled repos and duplicate projects, so plan an override file for names and placements. anvaka keeps label edits separate from generated data.

### Stability under weekly additions
- `UMAP.transform` assumes new data follows the training distribution ([docs](https://umap-learn.readthedocs.io/en/latest/transform.html)); a 2026 preprint finds out-of-sample points pile up on cluster peripheries through repulsion ([arXiv 2606.04451](https://arxiv.org/pdf/2606.04451)).
- [AlignedUMAP](https://umap-learn.readthedocs.io/en/latest/aligned_umap_basic_usage.html) `update` only looks backwards and keeps all old data.
- [Parametric UMAP with landmark loss](https://umap-learn.readthedocs.io/en/latest/transform_landmarked_pumap.html) holds old positions softly; too rigid and points cannot move when they should.
- **Recommendation:** freeze coordinates, regional roads, names and label zooms. Place each new document at a similarity-weighted position among its k nearest *frozen* neighbours in embedding space, then give it a free lot nearby; grow blocks only when a district fills. Refit rarely, as a named map version, initialised from or landmarked to the old one. This is independent of LocalMAP having a transform.

## What I could not verify
- Weber 2009 full text; the FHWA pages (timed out, so ranges come from the Alaska DOT copy); the Leeds Thomson & Brooks page (certificate expired; search text only).
- DRoLaS, SCOPE and the 2026 hybrid paper: snippets only. PNAS cost/benefit paper: abstract-level only.
- OpenMapTiles zoom rows are read from the merge SQL, not rendered tiles; "earliest" and "z13+" cells are loose. Protomaps also has country-specific overrides.
- Google Maps class-by-zoom behaviour and casing widths.
- My OSM numbers: four Western cities, one snapshot, crude dual-carriageway and junction clustering; bounding boxes include countryside. No block-shape measurement of my own.
- The detour test, mesh routing, runtime estimates and suggested gates are untested.
- Road-network critique of the recommendation from someone who built this exact mesh-routing design: none found.

## Search-pass note
Exa added the β-skeleton/Tokyo papers, the UMAP out-of-sample preprint, and MapLibre pull requests; Kagi mostly duplicated or gave Reddit/SEO leads. About 36 Exa and 8 Kagi queries.
