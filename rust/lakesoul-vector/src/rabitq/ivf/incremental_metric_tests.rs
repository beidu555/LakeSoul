use super::*;
use crate::LazyIvfIndex;
use crate::rabitq::ivf::{
    IdAndVecBatch, IvfRabitqIndex, Metric, RotatorType, SearchParams,
};
use crate::rabitq::key::IndexKey;
use crate::rabitq::segment::IndexStore;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use rand::Rng;
use rand::SeedableRng;
use std::sync::Arc;

fn unit_vector(rng: &mut StdRng, dim: usize) -> Vec<f32> {
    let mut v: Vec<f32> = (0..dim).map(|_| rng.gen_range(-1.0f32..1.0)).collect();
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    for x in &mut v {
        *x /= norm;
    }
    v
}

fn make_batch(ids: std::ops::Range<usize>, vectors: &[Vec<f32>]) -> IdAndVecBatch {
    IdAndVecBatch {
        ids: ids
            .map(|i| IndexKey::new((i as u64).to_le_bytes()))
            .collect(),
        vectors: vectors.iter().flat_map(|v| v.iter().copied()).collect(),
    }
}

/// Incremental writes (base segments + flushed deltas) must keep the same
/// index-only ranking quality as a fresh build for every supported metric.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incremental_delta_preserves_metric_recall() {
    let dim = 64usize;
    let nlist = 16usize;
    let bits = 7usize;
    let mut rng = StdRng::seed_from_u64(11);
    let base: Vec<Vec<f32>> = (0..2000).map(|_| unit_vector(&mut rng, dim)).collect();
    // Four incremental commits, like a stream of upsert writes: each one is
    // loaded from the on-disk segments and flushes its own delta segments.
    let commits: Vec<Vec<Vec<f32>>> = (0..4)
        .map(|_| (0..500).map(|_| unit_vector(&mut rng, dim)).collect())
        .collect();
    for metric in [Metric::L2, Metric::InnerProduct] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = format!("incremental-metric-{metric:?}");
        let istore = IndexStore::new(Arc::clone(&store), prefix.clone());
        let mut builder = IvfRabitqBuilder::new(
            dim,
            nlist,
            bits,
            metric,
            RotatorType::FhtKacRotator,
            7,
            true,
            7,
        );
        let base_batch = make_batch(0..base.len(), &base);
        builder.insert_batch(base_batch.clone()).unwrap();
        let index = builder
            .build(|| futures::stream::iter(vec![base_batch.clone()]))
            .await
            .unwrap();
        let (mut header, mut segments) =
            index.write_base_segments(&istore).await.unwrap();

        let mut next_id = base.len();
        for commit in &commits {
            let mut incremental = IvfRabitqBuilder::load(&istore, &header, &segments)
                .await
                .unwrap();
            let batch = make_batch(next_id..next_id + commit.len(), commit);
            next_id += commit.len();
            incremental.insert_batch(batch).unwrap();
            let (new_header, delta_segments) = incremental.flush(&istore).await.unwrap();
            header = new_header;
            segments.extend(delta_segments);
        }

        let loaded = IvfRabitqIndex::load_from_segments(&istore, &header, &segments)
            .await
            .unwrap();
        let lazy = LazyIvfIndex::open(
            Arc::clone(&store),
            &prefix.clone(),
            1,
            &header,
            &segments,
            None,
        )
        .await
        .unwrap();

        // Random query recall against brute force: self-queries would hide a
        // score-sign/offset mismatch because the row's own dot product wins
        // even when the whole segment is scored on a different scale.
        let all_vectors: Vec<Vec<f32>> = base
            .iter()
            .chain(commits.iter().flat_map(|commit| commit.iter()))
            .cloned()
            .collect();
        let all_ids: Vec<IndexKey> = (0..all_vectors.len())
            .map(|i| IndexKey::new((i as u64).to_le_bytes()))
            .collect();
        let mut hits = 0usize;
        let mut total = 0usize;
        for _ in 0..50 {
            let query = unit_vector(&mut rng, dim);
            let mut exact: Vec<(usize, f32)> = all_vectors
                .iter()
                .enumerate()
                .map(|(i, vector)| {
                    let score = match metric {
                        Metric::L2 => vector
                            .iter()
                            .zip(&query)
                            .map(|(a, b)| (a - b) * (a - b))
                            .sum::<f32>(),
                        Metric::InnerProduct => {
                            -vector.iter().zip(&query).map(|(a, b)| a * b).sum::<f32>()
                        }
                    };
                    (i, score)
                })
                .collect();
            exact.sort_by(|a, b| a.1.total_cmp(&b.1));
            let truth: Vec<IndexKey> = exact
                .iter()
                .take(10)
                .map(|(i, _)| all_ids[*i].clone())
                .collect();
            let got: Vec<IndexKey> = loaded
                .search(&query, SearchParams::new(10, nlist))
                .unwrap()
                .into_iter()
                .map(|hit| hit.id)
                .collect();
            hits += got.iter().filter(|id| truth.contains(id)).count();
            total += 10;
        }
        let recall = hits as f64 / total as f64;
        eprintln!("{metric:?}: random-query recall@10 = {recall:.3}");
        assert!(
            recall >= 0.9,
            "{metric:?}: incremental index-only recall@10 {recall:.3}"
        );
    }
}
