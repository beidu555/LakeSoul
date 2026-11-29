# ann-benchmarks upsert / compaction benchmark

- generated: 2026-11-29 10:21:37
- environment: local filesystem + PostgreSQL , loadavg 1.23, base=50000, batch=2000, rounds=5, queries=200
- search: index rerank, top-10, serial latency; recall@10 vs local brute force
- upsert: half overwrite + half append per batch; inline index maintenance included
- compaction: `table.rebuild_vector_index()` full retrain + re-encode
- metric: GIST = L2 on raw vectors; DeepImage/GloVe = IP on unit-normalised vectors (== cosine)

| dataset | group | dim | metric | base | nlist | nprobe | load rows/s | upsert p50 ms | upsert rows/s | search p50 ms (after load) | recall@10 (after load) | search p50 ms (after upserts) | recall@10 (after upserts) | rebuild ms | search p50 ms (after rebuild) | recall@10 (after rebuild) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gist | large | 960 | L2 | 50000 | 256 | 16 | 599.3 | 3624.3 | 552.1 | 356.76 | 0.947 | 421.97 | 0.942 | 14831.4 | 19.54 | 0.906 |
| gist | large | 960 | L2 | 50000 | 256 | 16 | 2103.0 | 831.2 | 1692.9 | 5.87 | 0.92 | 5.74 | 0.886 | 3175.0 | 5.75 | 0.886 |
| gist | small | 960 | L2 | 50000 | 64 | 8 | 654.6 | 3167.7 | 630.8 | 197.81 | 0.952 | 215.87 | 0.942 | 9537.0 | 18.88 | 0.915 |
| gist | small | 960 | L2 | 50000 | 64 | 8 | 2911.7 | 629.4 | 3142.8 | 5.44 | 0.932 | 5.6 | 0.925 | 1882.2 | 5.45 | 0.925 |
| deep | large | 96 | IP | 50000 | 256 | 16 | 6434.9 | 482.4 | 4099.2 | 2.88 | 0.949 | 2.92 | 0.928 | 738.5 | 2.95 | 0.928 |
| deep | large | 96 | L2 | 50000 | 256 | 16 | 6483.9 | 546.4 | 3641.9 | 2.82 | 0.947 | 2.89 | 0.932 | 764.6 | 2.93 | 0.932 |
| deep | small | 96 | IP | 50000 | 64 | 8 | 10775.3 | 215.4 | 9140.0 | 2.63 | 0.946 | 2.8 | 0.946 | 411.4 | 2.8 | 0.946 |
| deep | small | 96 | L2 | 50000 | 64 | 8 | 10650.2 | 215.4 | 9293.4 | 2.63 | 0.942 | 2.77 | 0.941 | 429.7 | 2.79 | 0.941 |
| glove | large | 200 | IP | 50000 | 256 | 16 | 5467.0 | 481.3 | 3691.8 | 3.37 | 0.792 | 3.34 | 0.778 | 1065.0 | 3.39 | 0.778 |
| glove | large | 200 | L2 | 50000 | 256 | 16 | 5480.7 | 475.6 | 3718.6 | 3.36 | 0.732 | 3.35 | 0.728 | 1005.7 | 3.36 | 0.728 |
| glove | small | 200 | IP | 50000 | 64 | 8 | 8299.9 | 261.4 | 7620.0 | 3.01 | 0.8 | 3.2 | 0.796 | 574.7 | 3.25 | 0.796 |
| glove | small | 200 | L2 | 50000 | 64 | 8 | 8091.2 | 262.5 | 7682.9 | 3.04 | 0.756 | 3.21 | 0.762 | 646.9 | 3.29 | 0.762 |
