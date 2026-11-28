# ann-benchmarks upsert / compaction benchmark

- generated: 2026-11-28 23:56:06
- environment: local filesystem + PostgreSQL jdbc:postgresql://127.0.0.1:32782/lakesoul_tutorial?stringtype=unspecified, loadavg 3.60, base=50000, batch=2000, rounds=5, queries=200
- search: index rerank, top-10, serial latency; recall@10 vs local brute force
- upsert: half overwrite + half append per batch; inline index maintenance included
- compaction: `table.rebuild_vector_index()` full retrain + re-encode
- metric: GIST = L2 on raw vectors; DeepImage/GloVe = IP on unit-normalised vectors (== cosine)

| dataset | group | dim | metric | base | nlist | nprobe | load rows/s | upsert p50 ms | upsert rows/s | search p50 ms (after load) | recall@10 (after load) | search p50 ms (after upserts) | recall@10 (after upserts) | rebuild ms | search p50 ms (after rebuild) | recall@10 (after rebuild) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gist | large | 960 | L2 | 50000 | 256 | 16 | 599.3 | 3624.3 | 552.1 | 356.76 | 0.947 | 421.97 | 0.942 | 14831.4 | 19.54 | 0.906 |
| gist | small | 960 | L2 | 50000 | 64 | 8 | 654.6 | 3167.7 | 630.8 | 197.81 | 0.952 | 215.87 | 0.942 | 9537.0 | 18.88 | 0.915 |
| deep | large | 96 | IP | 50000 | 256 | 16 | 1647.4 | 1787.0 | 1124.1 | 347.02 | 0.583 | 426.09 | 0.594 | 3513.9 | 9.01 | 0.938 |
| deep | large | 96 | L2 | 50000 | 256 | 16 | 1636.7 | 1785.4 | 1111.3 | 350.16 | 0.93 | 424.52 | 0.926 | 3257.6 | 9.14 | 0.939 |
| deep | small | 96 | IP | 50000 | 64 | 8 | 2322.2 | 1061.0 | 1876.2 | 112.21 | 0.602 | 129.15 | 0.611 | 2014.6 | 8.9 | 0.937 |
| deep | small | 96 | L2 | 50000 | 64 | 8 | 2319.3 | 1077.7 | 1866.0 | 112.01 | 0.936 | 127.8 | 0.923 | 1898.6 | 9.15 | 0.936 |
| glove | large | 200 | IP | 50000 | 256 | 16 | 1635.6 | 1397.1 | 1430.2 | 241.99 | 0.013 | 298.57 | 0.013 | 4523.5 | 10.83 | 0.808 |
| glove | large | 200 | L2 | 50000 | 256 | 16 | 1632.8 | 1417.0 | 1411.0 | 267.48 | 0.929 | 323.17 | 0.925 | 4591.7 | 11.04 | 0.738 |
| glove | small | 200 | IP | 50000 | 64 | 8 | 1864.6 | 1212.1 | 1649.7 | 106.03 | 0.013 | 120.34 | 0.013 | 2767.6 | 10.96 | 0.805 |
| glove | small | 200 | L2 | 50000 | 64 | 8 | 1867.2 | 1217.7 | 1625.5 | 108.61 | 0.819 | 121.29 | 0.815 | 2725.6 | 10.86 | 0.768 |
