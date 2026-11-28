# ann-benchmarks upsert / compaction benchmark

- generated: 2026-11-29 02:23:52
- environment: local filesystem + PostgreSQL , loadavg 1.25, base=50000, batch=2000, rounds=5, queries=200
- search: index rerank, top-10, serial latency; recall@10 vs local brute force
- upsert: half overwrite + half append per batch; inline index maintenance included
- compaction: `table.rebuild_vector_index()` full retrain + re-encode
- metric: GIST = L2 on raw vectors; DeepImage/GloVe = IP on unit-normalised vectors (== cosine)

| dataset | group | dim | metric | base | nlist | nprobe | load rows/s | upsert p50 ms | upsert rows/s | search p50 ms (after load) | recall@10 (after load) | search p50 ms (after upserts) | recall@10 (after upserts) | rebuild ms | search p50 ms (after rebuild) | recall@10 (after rebuild) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gist | large | 960 | L2 | 50000 | 256 | 16 | 599.3 | 3624.3 | 552.1 | 356.76 | 0.947 | 421.97 | 0.942 | 14831.4 | 19.54 | 0.906 |
| gist | small | 960 | L2 | 50000 | 64 | 8 | 654.6 | 3167.7 | 630.8 | 197.81 | 0.952 | 215.87 | 0.942 | 9537.0 | 18.88 | 0.915 |
| deep | large | 96 | IP | 50000 | 256 | 16 | 4902.9 | 725.5 | 2740.1 | 102.66 | 0.861 | 131.83 | 0.859 | 796.7 | 2.94 | 0.938 |
| deep | large | 96 | L2 | 50000 | 256 | 16 | 1636.7 | 1785.4 | 1111.3 | 350.16 | 0.93 | 424.52 | 0.926 | 3257.6 | 9.14 | 0.939 |
| deep | small | 96 | IP | 50000 | 64 | 8 | 8974.3 | 334.3 | 5954.2 | 36.3 | 0.914 | 42.0 | 0.906 | 407.8 | 2.68 | 0.937 |
| deep | small | 96 | L2 | 50000 | 64 | 8 | 2319.3 | 1077.7 | 1866.0 | 112.01 | 0.936 | 127.8 | 0.923 | 1898.6 | 9.15 | 0.936 |
| glove | large | 200 | IP | 50000 | 256 | 16 | 6560.8 | 392.4 | 5056.7 | 50.51 | 0.259 | 61.33 | 0.258 | 1016.4 | 3.29 | 0.808 |
| glove | large | 200 | L2 | 50000 | 256 | 16 | 1632.8 | 1417.0 | 1411.0 | 267.48 | 0.929 | 323.17 | 0.925 | 4591.7 | 11.04 | 0.738 |
| glove | small | 200 | IP | 50000 | 64 | 8 | 8437.9 | 320.7 | 6251.5 | 29.24 | 0.506 | 33.99 | 0.514 | 582.7 | 3.24 | 0.805 |
| glove | small | 200 | L2 | 50000 | 64 | 8 | 1867.2 | 1217.7 | 1625.5 | 108.61 | 0.819 | 121.29 | 0.815 | 2725.6 | 10.86 | 0.768 |
