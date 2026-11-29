# ann-benchmarks upsert / compaction benchmark

- generated: 2026-11-29 13:09:35
- environment: local filesystem + PostgreSQL jdbc:postgresql://127.0.0.1:32782/lakesoul_tutorial?stringtype=unspecified, loadavg 5.56, base=1000000, batch=50000, rounds=5, queries=100
- search: index rerank, top-10, serial latency; recall@10 vs local brute force
- upsert: half overwrite + half append per batch; inline index maintenance included
- compaction: `table.rebuild_vector_index()` full retrain + re-encode
- metric: GIST = L2 on raw vectors; DeepImage/GloVe = IP on unit-normalised vectors (== cosine)

| dataset | group | dim | metric | base | nlist | nprobe | load rows/s | upsert p50 ms | upsert rows/s | search p50 ms (after load) | recall@10 (after load) | search p50 ms (after upserts) | recall@10 (after upserts) | rebuild ms | search p50 ms (after rebuild) | recall@10 (after rebuild) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gist | large | 960 | L2 | 1000000 | 256 | 16 | 2597.3 | 12592.8 | 3279.3 | 264.22 | 0.938 | 492.23 | 0.922 | 66415.6 | 24.09 | 0.942 |
| deep | large | 96 | IP | 1000000 | 256 | 16 | 32096.0 | 1726.4 | 26770.7 | 3.32 | 0.946 | 3.51 | 0.923 | 4408.7 | 3.44 | 0.923 |
| glove | large | 200 | IP | 1183514 | 256 | 16 | 16150.5 | 2940.7 | 15008.7 | 3.98 | 0.809 | 4.83 | 0.793 | 15080.4 | 4.78 | 0.793 |
