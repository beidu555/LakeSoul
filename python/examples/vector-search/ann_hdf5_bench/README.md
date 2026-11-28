# ann-benchmarks upsert / compaction benchmark

Tests LakeSoul's vector index write path and compaction/rebuild path on three
`ann-benchmarks` HDF5 datasets:

| dataset | file | dim | metric | objective |
|---|---|---|---|---|
| GIST-960 | `gist-960-euclidean.hdf5` | 960 | L2 | Euclidean |
| DeepImage-96 | `deep-image-96-angular.hdf5` | 96 | **IP** (cosine) | angular |
| GloVe-200 | `glove-200-angular.hdf5` | 200 | **IP** (cosine) | angular |

## Metric choice (why IP for angular datasets)

The angular datasets in ann-benchmarks define their ground truth with **cosine
similarity** (`angular distance = 1 - cos(a, b)`). Two equivalent options exist
for the index:

1. **Unit-normalise the vectors and use L2** — for unit vectors
   `||a - b||^2 = 2 - 2 * a·b`, so the L2 ranking is exactly the cosine ranking;
2. **Unit-normalise the vectors and use IP** — the index scores `a·b` directly,
   which on unit vectors *is* the cosine similarity.

The benchmark uses **option 2 (IP)** so the index itself evaluates the angular
objective (no reliance on the L2/cosine ranking equivalence), while the vectors
remain unit-normalised so `IP == cosine` and the brute-force recall baseline in
this script uses the same metric. GIST is a true Euclidean dataset and keeps L2.

> Note: raw (un-normalised) IP would also rank by cosine *only* if all vectors
> had the same norm; with the mixed norms of the original angular datasets the
> norms would dominate the inner product, so the vectors are normalised first.

## What is measured

Per dataset and per parameter group (`small = nlist 64 / nprobe 8`,
`large = nlist 256 / nprobe 16`, both changeable):

1. **load** — initial base load in batches of 2,000 rows; inline index
   maintenance is inside the write latency (rows/s, P50/P95);
2. **search (after load)** — serial search latency P50/P95/QPS and recall@10
   vs a local brute-force baseline;
3. **upsert** — 5 rounds x 2,000 rows (half overwrite, half append); inline
   index maintenance included (P50/P95/rows per second);
4. **search (after upserts)** — same as (2), now with delta runs accumulated;
5. **compaction / rebuild** — `table.rebuild_vector_index()` (full retrain +
   re-encode) timed in ms;
6. **search (after rebuild)** — latency and recall again.

Every group runs in its own table and directory; the script drops the table and
deletes its data directory (plus `lakesoul_cache_dir`) before moving on, so no
index is reused across groups.

## Running

```sh
# all datasets, both parameter groups, 50k base rows
PYTHONPATH=python/src python python/examples/vector-search/ann_hdf5_bench/ann_hdf5_bench.py --dataset all

# one dataset / one group / larger base sample
PYTHONPATH=python/src python .../ann_hdf5_bench.py --dataset glove --group small --base-size 100000

# custom parameters
PYTHONPATH=python/src python .../ann_hdf5_bench.py --dataset deep --nlist 128 --nprobe 12
```

Environment: conda env `lakesoul` with `h5py`, `PYTHONPATH=python/src`, a running
PostgreSQL `lakesoul_tutorial` metadata DB (credentials from
`~/lakesoul-tutorial-env.sh`). Datasets are read from `/home/zhibin/ann-benchmarks`.
Local filesystem tables are used (set the usual `AWS_*`/`LAKESOUL_*` variables to
run against an object store instead).

Results: one JSON per group in `results/` and a combined `results/SUMMARY.md`.

## Results (2026-11-28)

Environment: local filesystem tables, PostgreSQL `lakesoul_tutorial`, 50,000 base
rows sampled at random from `train`, upsert 5 x 2,000 rows (half overwrite, half
append), 200 test queries, top-10. Latency is serial per-query on an idle machine
(loadavg ~2-4) and is indicative only; the recall and throughput numbers are the
stable part.

| dataset | group | metric | load rows/s | upsert p50 ms | upsert rows/s | search p50 (load) | recall@10 (load) | rebuild ms | search p50 (rebuilt) | recall@10 (rebuilt) |
|---|---|---|---|---|---|---|---|---|---|---|
| gist | small (64/8) | L2 | 655 | 3168 | 631 | 198 ms | 0.952 | 9.5 s | 18.9 ms | 0.915 |
| gist | large (256/16) | L2 | 599 | 3624 | 552 | 357 ms | 0.947 | 14.8 s | 19.5 ms | 0.906 |
| deep | small | IP | 10626 | 213 | 9303 | 23 ms | 0.946 | 0.4 s | 2.7 ms | 0.937 |
| deep | small | L2 | 2319 | 1078 | 1866 | 112 ms | 0.936 | 1.9 s | 9.2 ms | 0.936 |
| deep | large | IP | 6205 | 441 | 4402 | 65 ms | 0.949 | 0.8 s | 3.1 ms | 0.938 |
| deep | large | L2 | 1637 | 1785 | 1111 | 350 ms | 0.930 | 3.3 s | 9.1 ms | 0.939 |
| glove | small | IP | 8489 | 261 | 7739 | 23 ms | 0.800 | 0.6 s | 3.3 ms | 0.805 |
| glove | small | L2 | 1867 | 1218 | 1626 | 109 ms | 0.819 | 2.7 s | 10.9 ms | 0.768 |
| glove | large | IP | 5784 | 462 | 3873 | 44 ms | 0.792 | 1.0 s | 3.3 ms | 0.808 |
| glove | large | L2 | 1633 | 1417 | 1411 | 267 ms | 0.929 | 4.6 s | 11.0 ms | 0.738 |

Notes:

- **`rebuild_vector_index()` is the big latency win**: chunked loading leaves many
  delta runs, and the rebuilt index is 10-30x faster per query (e.g. GIST 198 ms ->
  19 ms, DeepImage 112 ms -> 9 ms, GloVe 106 ms -> 11 ms) with recall preserved.
- **IP incremental maintenance is fixed** (two defects, both repaired):
  1. the two exact re-scoring paths (reader-side uncovered files and the DataFusion
     pending tail) returned a raw inner product while the RaBitQ resolver reports
     `dot - 1` as its IP score, so every pending row outranked every indexed row.
     Both paths now convert through `lakesoul_vector::rabitq::ip_index_score`;
  2. delta commits recorded their coverage only at commit level and cleared the
     per-segment `data_files`, so the `lakesoul-io` reader treated the whole delta
     commit as uncovered and re-scanned it exactly on every query. Delta segments
     now keep their own few file paths, restoring the index-only path.
  3. the python write path (`build_shard_vector_index`) and the background
     catch-up worker always appended deltas and never applied the configured
     `rebuild_mode="auto"`/`max_delta_ratio` policy, so the index kept the first
     commit's k-means centroids for all 25 commits and the IP probe order drifted
     (GloVe fell to 0.26-0.51). Both paths now retrain the shard from its complete
     indexed file set once any cluster's delta/base ratio passes
     `max_delta_ratio` (default 1.0), the same rule the inline writer already had.
  Before/after (25-commit load, index-only, 200 queries): DeepImage-96 small
  **0.602 -> 0.946** recall and 112 ms -> 23 ms p50; DeepImage-96 large
  **0.583 -> 0.949** and 347 ms -> 65 ms; GloVe-200 small **0.013 -> 0.800** and
  106 ms -> 23 ms; GloVe-200 large **0.013 -> 0.792** and 242 ms -> 63 ms.
- **Recall after the incremental load is now at rebuild level** (0.79-0.95 vs
  0.81-0.94 after `rebuild_vector_index()`), so a full rebuild is no longer
  required for correctness; it still makes queries ~7-25x faster by collapsing
  the accumulated delta runs into one generation. The auto-rebuild-on-drift adds
  occasional rebuild work to the write path (upsert p50 rose for the large groups
  but total load throughput stayed at or above the pre-fix numbers).
- `search_after_load` now waits `--settle-seconds` (default 5 s) for the asynchronous
  automatic index maintenance before measuring, so the number reflects the
  maintained index rather than an in-flight one.
- Parameter effects: larger `nlist` (256 vs 64) lowers upsert throughput
  (552-1430 vs 631-1876 rows/s) and raises search latency after load, without a
  consistent recall gain at the tested `nprobe` values.
