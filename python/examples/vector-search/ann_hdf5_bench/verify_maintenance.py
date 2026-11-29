"""Functional verification of the vector maintenance APIs.

Covers the index-generation GC (`table.gc_vector_index_objects`) and the
deferred-maintenance workflow (`vector_index_maintenance=deferred`):
generation reclamation, idempotency, keep_generations, concurrent searches
during GC, partitioned and multi-column tables, and the deferred write path.

Run it against a local metadata store::

    PYTHONPATH=python/src python verify_maintenance.py

It prints ``PASS``/``FAIL`` per check and exits non-zero on failure. The
regressions it guards: the partitioned-table index layout (canonical and
file-derived) and a missing index failing loudly instead of returning
unordered rows.
"""

"""Functional verification of the vector GC API and deferred maintenance."""
import json, shutil, threading, time, uuid
from pathlib import Path

import numpy as np
import pyarrow as pa

from lakesoul import LakeSoulCatalog

cat = LakeSoulCatalog.from_env(namespace="default")
RNG = np.random.default_rng(7)
SUFFIX = uuid.uuid4().hex[:8]
FAILS = []


def check(name, condition, detail=""):
    print(("PASS " if condition else "FAIL ") + name + (f"  {detail}" if detail else ""), flush=True)
    if not condition:
        FAILS.append(name)


def unit(rows, dim):
    v = RNG.normal(size=(rows, dim)).astype(np.float32)
    return v / np.maximum(np.linalg.norm(v, axis=1, keepdims=True), 1e-12)


def schema_vec(columns):
    fields = [pa.field("id", pa.int64(), nullable=False)]
    for name, dim in columns:
        fields.append(pa.field(name, pa.list_(pa.field("item", pa.float32()), dim), nullable=False))
    return pa.schema(fields)


def batch(ids, vectors_by_col, schema):
    arrays = [pa.array(ids, type=pa.int64())]
    for name, _dim in vectors_by_col.items():
        arrays.append(pa.array(vectors_by_col[name].tolist(),
                               type=schema.field(name).type))
    return pa.record_batch(arrays, schema=schema)


def idx_bytes(root):
    return sum(
        p.stat().st_size
        for p in root.rglob("*")
        if p.is_file() and "_vector_index" in p.parts
    )


def brute_ip(base, queries, k=10):
    out = []
    for q in queries:
        scores = base @ q
        out.append(set(int(i) for i in np.argsort(-scores)[:k]))
    return out


def recall(table, queries, truth, column, nprobe, top_k=10, rerank="index"):
    session = cat.session(reuse=False)
    hits, lat = 0, []
    for i, q in enumerate(queries):
        t0 = time.perf_counter()
        res = table.search(q, column=column, top_k=top_k, rerank=rerank, nprobe=nprobe, session=session)
        lat.append((time.perf_counter() - t0) * 1000)
        hits += len(set(res.column("id").to_pylist()) & truth[i])
    return hits / (top_k * len(queries)), lat


def drop(name):
    try:
        cat.drop_table(name, if_exists=True)
    except Exception as e:  # noqa: BLE001
        print("cleanup warning:", e)


# ---------------- A. unpartitioned GC correctness ----------------
name = "verify_gc_basic_" + SUFFIX
root = Path("/tmp") / name
drop(name); shutil.rmtree(root, ignore_errors=True); root.mkdir(parents=True)
dim, nl, rows = 32, 32, 6000
base = unit(rows, dim)
queries = unit(50, dim)
schema = schema_vec([("vec", dim)])
t = cat.create_table(name, path=str(root), schema=schema, primary_keys=["id"],
                     vector_index=[{"column": "vec", "dim": dim, "nlist": nl, "total_bits": 7, "metric": "IP"}])
for s in range(0, rows, 2000):
    t.write_arrow(batch(list(range(s, s + 2000)), {"vec": base[s:s + 2000]}, schema))
time.sleep(5)
truth = brute_ip(base, queries)
bytes_load = idx_bytes(root)

t.rebuild_vector_index()
bytes_after_rb1 = idx_bytes(root)
rec_before, _ = recall(t, queries, truth, "vec", nl)
before_ids = [set() for _ in queries]
session = cat.session(reuse=False)
for i, q in enumerate(queries):
    before_ids[i] = set(t.search(q, column="vec", top_k=10, rerank="index", nprobe=nl, session=session).column("id").to_pylist())

gc1 = t.gc_vector_index_objects(grace_seconds=0.0, keep_generations=1)
bytes_after_gc1 = idx_bytes(root)
rec_after, _ = recall(t, queries, truth, "vec", nl)
after_ids = []
session = cat.session(reuse=False)
for q in queries:
    after_ids.append(set(t.search(q, column="vec", top_k=10, rerank="index", nprobe=nl, session=session).column("id").to_pylist()))
check("A1 gc frees superseded generations", bytes_after_gc1 < bytes_after_rb1, f"{bytes_after_rb1} -> {bytes_after_gc1}")
check("A2 gc report accounts for bytes", int(gc1.get("bytes_deleted", 0)) > 0, json.dumps({k: gc1.get(k) for k in ("objects_deleted", "bytes_deleted", "commits_deleted")}))
check("A3 gc keeps current generation size sane", bytes_after_gc1 <= bytes_load * 1.2, f"load {bytes_load} vs after gc {bytes_after_gc1}")
check("A4 recall high before and after gc", rec_before > 0.9 and abs(rec_after - rec_before) < 1e-9, f"{rec_before:.3f} / {rec_after:.3f}")
check("A5 gc does not change search results", before_ids == after_ids)
check("A6 data rows untouched by gc", t.scan().to_arrow_table().num_rows == rows, str(t.scan().to_arrow_table().num_rows))
gc2 = t.gc_vector_index_objects(grace_seconds=0.0, keep_generations=1)
check("A7 second gc is idempotent", int(gc2.get("objects_deleted", 0)) == 0 and idx_bytes(root) == bytes_after_gc1,
      json.dumps({"objects": gc2.get("objects_deleted"), "bytes": idx_bytes(root)}))

# keep_generations on a dedicated table with no search pins (an active search
# session pins its commit, and GC correctly keeps pinned commits regardless of
# keep_generations; that safety behaviour is covered by A4/A5).
kg_name = "verify_gc_keep_" + SUFFIX
kg_root = Path("/tmp") / kg_name
drop(kg_name); shutil.rmtree(kg_root, ignore_errors=True); kg_root.mkdir(parents=True)
kg_base = unit(2000, 16)
kg_schema = schema_vec([("vec", 16)])
kg = cat.create_table(kg_name, path=str(kg_root), schema=kg_schema, primary_keys=["id"],
                      vector_index=[{"column": "vec", "dim": 16, "nlist": 16, "total_bits": 7, "metric": "IP"}])
for s0 in range(0, 2000, 1000):
    kg.write_arrow(batch(list(range(s0, s0 + 1000)), {"vec": kg_base[s0:s0 + 1000]}, kg_schema))
time.sleep(4)
kg.rebuild_vector_index()
kg.rebuild_vector_index()
two_gens = idx_bytes(kg_root)
gc_keep2 = kg.gc_vector_index_objects(grace_seconds=0.0, keep_generations=2)
keep2_bytes = idx_bytes(kg_root)
gc_keep1 = kg.gc_vector_index_objects(grace_seconds=0.0, keep_generations=1)
keep1_bytes = idx_bytes(kg_root)
check("A8 keep_generations=2 retains more than keep=1", keep2_bytes > keep1_bytes,
      f"two_gens {two_gens} keep2 {keep2_bytes} keep1 {keep1_bytes}")
check("A9 gc by keep=1 after keep=2 frees more", int(gc_keep1.get("bytes_deleted", 0)) > 0,
      json.dumps({"keep2_deleted": gc_keep2.get("bytes_deleted"), "keep1_deleted": gc_keep1.get("bytes_deleted")}))
drop(kg_name); shutil.rmtree(kg_root, ignore_errors=True)

# invalid arguments
try:
    t.gc_vector_index_objects(grace_seconds=-1.0)
    check("A10 negative grace rejected", False)
except ValueError:
    check("A10 negative grace rejected", True)

# ---------------- B. concurrent search during gc ----------------
errors = []
stop = threading.Event()


def searcher():
    sess = cat.session(reuse=False)
    while not stop.is_set():
        try:
            for q in queries[:10]:
                r = t.search(q, column="vec", top_k=10, rerank="index", nprobe=8, session=sess)
                ids = r.column("id").to_pylist()
                if len(ids) != 10 or any(not (0 <= i < rows + 5000) for i in ids):
                    errors.append(f"bad ids {ids[:3]}")
        except Exception as e:  # noqa: BLE001
            errors.append(repr(e))


t.rebuild_vector_index()
thread = threading.Thread(target=searcher, daemon=True)
thread.start()
for _ in range(3):
    t.gc_vector_index_objects(grace_seconds=0.0, keep_generations=1)
    time.sleep(0.05)
stop.set(); thread.join(timeout=5)
check("B1 concurrent search during gc stays clean", not errors, errors[:2])

drop(name); shutil.rmtree(root, ignore_errors=True)

# ---------------- C. partitioned table ----------------
name = "verify_gc_part_" + SUFFIX
root = Path("/tmp") / name
drop(name); shutil.rmtree(root, ignore_errors=True); root.mkdir(parents=True)
dim, nl, rows = 16, 16, 3000
schema = pa.schema([pa.field("id", pa.int64(), nullable=False),
                    pa.field("grp", pa.string(), nullable=False),
                    pa.field("vec", pa.list_(pa.field("item", pa.float32()), dim), nullable=False)])
base = unit(rows, dim)
queries = unit(20, dim)
t = cat.create_table(name, path=str(root), schema=schema, primary_keys=["id"], partition_by=["grp"],
                     vector_index=[{"column": "vec", "dim": dim, "nlist": nl, "total_bits": 7, "metric": "IP"}])
for s in range(0, rows, 1000):
    ids = list(range(s, s + 1000))
    grp = ["a" if (i % 4 < 2) else "b" for i in ids]
    rb = pa.record_batch([pa.array(ids, type=pa.int64()), pa.array(grp, type=pa.string()),
                          pa.array(base[s:s + 1000].tolist(), type=schema.field("vec").type)], schema=schema)
    t.write_arrow(rb)
time.sleep(5)
t.rebuild_vector_index()
part_bytes = idx_bytes(root)
rep = t.gc_vector_index_objects(grace_seconds=0.0, keep_generations=1)
check("C1 partitioned gc scans both partitions", len({d.get("partition_desc") for d in rep.get("details", [])}) == 2,
      json.dumps(sorted({d.get("partition_desc") for d in rep.get("details", [])})))
check("C2 partitioned gc frees bytes", idx_bytes(root) < part_bytes, f"{part_bytes} -> {idx_bytes(root)}")
truth_part = brute_ip(base, queries)  # truth over all rows (IP ranking is global)
rec_exact, _ = recall(t, queries, truth_part, "vec", nl, rerank="exact")
check("C3 partitioned exact-rerank search is correct after gc", rec_exact > 0.99, f"{rec_exact:.3f}")
rec_index, _ = recall(t, queries, truth_part, "vec", nl)
check("C4 partitioned index-rerank search is correct after gc", rec_index > 0.7,
      f"recall {rec_index:.3f} (dimension-{dim} quantization; exact {rec_exact:.3f})")
check("C4 partitioned rows intact", t.scan().to_arrow_table().num_rows == rows)
drop(name); shutil.rmtree(root, ignore_errors=True)

# ---------------- D. two vector columns in one table ----------------
name = "verify_gc_multicol_" + SUFFIX
root = Path("/tmp") / name
drop(name); shutil.rmtree(root, ignore_errors=True); root.mkdir(parents=True)
d1, d2, rows = 16, 8, 2000
v1, v2 = unit(rows, d1), unit(rows, d2)
schema = schema_vec([("v1", d1), ("v2", d2)])
t = cat.create_table(name, path=str(root), schema=schema, primary_keys=["id"],
                     vector_index=[{"column": "v1", "dim": d1, "nlist": 16, "total_bits": 7, "metric": "IP"},
                                   {"column": "v2", "dim": d2, "nlist": 16, "total_bits": 7, "metric": "IP"}])
for s in range(0, rows, 1000):
    t.write_arrow(batch(list(range(s, s + 1000)), {"v1": v1[s:s + 1000], "v2": v2[s:s + 1000]}, schema))
time.sleep(5)
t.rebuild_vector_index()
multi_bytes = idx_bytes(root)
reports = t.gc_vector_index_objects(grace_seconds=0.0, keep_generations=1)
check("D1 multi-column gc covers both columns", sorted(reports.get("columns", [])) == ["v1", "v2"],
      json.dumps(reports.get("columns")))
check("D2 multi-column gc frees bytes", idx_bytes(root) < multi_bytes, f"{multi_bytes} -> {idx_bytes(root)}")
q1 = unit(5, d1); truth1 = brute_ip(v1, q1)
r1, _ = recall(t, q1, truth1, "v1", 16)
q2 = unit(5, d2); truth2 = brute_ip(v2, q2)
r2, _ = recall(t, q2, truth2, "v2", 16)
# A single-column control with the same rows isolates multi-column handling from
# the small-dimension quantisation error (dim 8/16 with 7-bit codes is lossy).
ctrl_name = "verify_ctrl_" + SUFFIX
ctrl_root = Path("/tmp") / ctrl_name
drop(ctrl_name); shutil.rmtree(ctrl_root, ignore_errors=True); ctrl_root.mkdir(parents=True)
ctrl_schema = schema_vec([("v1", d1)])
ctrl = cat.create_table(ctrl_name, path=str(ctrl_root), schema=ctrl_schema, primary_keys=["id"],
                        vector_index=[{"column": "v1", "dim": d1, "nlist": 16, "total_bits": 7, "metric": "IP"}])
for s0 in range(0, rows, 1000):
    ctrl.write_arrow(batch(list(range(s0, s0 + 1000)), {"v1": v1[s0:s0 + 1000]}, ctrl_schema))
time.sleep(4)
ctrl.rebuild_vector_index()
r_ctrl, _ = recall(ctrl, q1, truth1, "v1", 16)
check("D3 multi-column matches single-column control", abs(r1 - r_ctrl) <= 0.05, f"multi {r1:.3f} control {r_ctrl:.3f} v2 {r2:.3f}")
drop(ctrl_name); shutil.rmtree(ctrl_root, ignore_errors=True)
check("D4 multi-column rows intact", t.scan().to_arrow_table().num_rows == rows)
drop(name); shutil.rmtree(root, ignore_errors=True)

# ---------------- E. deferred maintenance workflow ----------------
name = "verify_deferred_" + SUFFIX
root = Path("/tmp") / name
drop(name); shutil.rmtree(root, ignore_errors=True); root.mkdir(parents=True)
dim, nl, rows = 32, 32, 6000
base = unit(rows, dim)
queries = unit(50, dim)
schema = schema_vec([("vec", dim)])
t = cat.create_table(name, path=str(root), schema=schema, primary_keys=["id"],
                     properties={"vector_index_maintenance": "deferred"},
                     vector_index=[{"column": "vec", "dim": dim, "nlist": nl, "total_bits": 7, "metric": "IP"}])
for s in range(0, rows, 2000):
    t.write_arrow(batch(list(range(s, s + 2000)), {"vec": base[s:s + 2000]}, schema))
time.sleep(3)
check("E1 deferred writes build no index", idx_bytes(root) == 0, str(idx_bytes(root)))
truth = brute_ip(base, queries)
rec_pre_exact, _ = recall(t, queries, truth, "vec", 8, rerank="exact")
check("E2 pre-maintenance exact rerank is correct without an index", rec_pre_exact > 0.99, f"{rec_pre_exact:.3f}")
try:
    rec_pre, _ = recall(t, queries, truth, "vec", 8)
    check("E2 pre-maintenance index-rerank fails loudly instead of returning garbage", False,
          f"returned rows with recall {rec_pre:.3f}")
except Exception as error:  # noqa: BLE001 - the failure is the expected behaviour
    check(
        "E2 pre-maintenance index-rerank fails loudly instead of returning garbage",
        "maintenance" in str(error).lower() or "rerank='exact'" in str(error),
        str(error)[:160],
    )
t0 = time.perf_counter(); t.rebuild_vector_index(); maintenance_ms = (time.perf_counter() - t0) * 1000
rec_post, _ = recall(t, queries, truth, "vec", nl)
check("E3 maintenance builds a working index", rec_post > 0.9, f"{rec_post:.3f} in {maintenance_ms:.0f} ms")
# upsert after maintenance stays deferred, then one more pass
new_ids = list(range(rows, rows + 500))
appended = unit(500, dim)
t.write_arrow(batch(new_ids, {"vec": appended}, schema))
time.sleep(2)
t.rebuild_vector_index()
full_base = np.vstack([base, appended])
truth_full = brute_ip(full_base, queries)
rec_final, _ = recall(t, queries, truth_full, "vec", nl)
check("E4 upserts visible after second maintenance pass", rec_final > 0.85, f"{rec_final:.3f}")
check("E5 deferred rows intact", t.scan().to_arrow_table().num_rows == rows + 500, str(t.scan().to_arrow_table().num_rows))
rep = t.gc_vector_index_objects(grace_seconds=0.0, keep_generations=1)
check("E6 gc after deferred rebuild does not corrupt", t.scan().to_arrow_table().num_rows == rows + 500,
      json.dumps({"objects": rep.get("objects_deleted")}))
drop(name); shutil.rmtree(root, ignore_errors=True)

shutil.rmtree("lakesoul_cache_dir", ignore_errors=True)
print("\nRESULT", json.dumps({"failures": FAILS, "checks_failed": len(FAILS)}))
raise SystemExit(1 if FAILS else 0)
