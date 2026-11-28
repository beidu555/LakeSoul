// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Process-local cache for small ranges of immutable object-store objects.
//!
//! Several independent readers open the same immutable data or index object
//! inside one write (the shape of the file's metadata block is fetched by each
//! Vortex opener before the payload is read). On an object store every such
//! open is a request: the same 64 KiB header range can be fetched five times
//! for a single 115 KB file. This cache keeps small bounded responses addressable
//! by `(store identity, path, range)` and serves repeats from memory.
//!
//! Correctness is tied to immutability: LakeSoul data files (`*.vortex`) and
//! cluster segment payloads (`*.seg`) are written under unique, never rewritten
//! names, so a cached range can never become stale. The cache is disabled unless
//! `LAKESOUL_OBJECT_STORE_READ_CACHE_BYTES` gives it a non-zero byte budget, and
//! it refuses conditional or versioned requests and ranges larger than
//! `LAKESOUL_OBJECT_STORE_READ_CACHE_RANGE_BYTES` (default 128 KiB).

use bytes::Bytes;
use object_store::{Attributes, ObjectMeta, path::Path};
use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock};

/// Upper bound for a single cached range unless overridden.
const DEFAULT_MAX_RANGE_BYTES: u64 = 128 * 1024;

/// Identity of one cached range.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct CacheKey {
    /// Address of the wrapped store: identical prefixes in different buckets
    /// or endpoints must never share entries.
    store: usize,
    path: String,
    start: u64,
    end: u64,
}

/// One cached small range, with the metadata a `GetResult` must carry back.
#[derive(Clone, Debug)]
pub(crate) struct CachedRange {
    pub(crate) bytes: Bytes,
    pub(crate) meta: ObjectMeta,
    pub(crate) attributes: Attributes,
}

/// One cached immutable object fetched whole because it is small.
#[derive(Debug)]
pub(crate) struct CachedObject {
    pub(crate) bytes: Bytes,
    pub(crate) meta: ObjectMeta,
    pub(crate) attributes: Attributes,
}

/// A data object is fetched whole only when it is at most this large, and only
/// for requests that ask for a substantial range; small header/centroid probes
/// stay ordinary range reads.
pub(crate) const WHOLE_OBJECT_MAX_BYTES: u64 = 512 * 1024;
/// Minimum requested range that may trigger the whole-object path.
pub(crate) const WHOLE_OBJECT_MIN_RANGE_BYTES: u64 = 16 * 1024;

struct CacheInner {
    entries: HashMap<CacheKey, Arc<CachedRange>>,
    order: VecDeque<CacheKey>,
    bytes: usize,
    budget: usize,
    objects: HashMap<(usize, String), Arc<CachedObject>>,
    object_order: VecDeque<(usize, String)>,
    object_bytes: usize,
    object_budget: usize,
    sizes: HashMap<(usize, String), u64>,
    attempts: HashMap<(usize, String), u8>,
}

/// Byte-budgeted LRU of small immutable ranges.
pub(crate) struct ReadCache {
    inner: Mutex<CacheInner>,
    max_range: u64,
}

impl ReadCache {
    pub(crate) fn new(budget: usize, max_range: u64) -> Self {
        Self {
            inner: Mutex::new(CacheInner {
                entries: HashMap::new(),
                order: VecDeque::new(),
                bytes: 0,
                budget,
                objects: HashMap::new(),
                object_order: VecDeque::new(),
                object_bytes: 0,
                object_budget: budget.saturating_mul(3) / 4,
                sizes: HashMap::new(),
                attempts: HashMap::new(),
            }),
            max_range: max_range.max(1),
        }
    }

    /// Whether a request is eligible: a small bounded range of an immutable
    /// object. Conditional, versioned and unbounded requests are never cached.
    pub(crate) fn eligible(&self, range: &Range<u64>) -> bool {
        range.start < range.end && range.end - range.start <= self.max_range
    }

    /// Returns the cached range, refreshing its LRU position.
    pub(crate) fn get(
        &self,
        store: usize,
        path: &Path,
        range: &Range<u64>,
    ) -> Option<Arc<CachedRange>> {
        let key = key(store, path, range);
        let mut inner = self.inner.lock().ok()?;
        let value = inner.entries.get(&key).cloned()?;
        inner.order.retain(|cached| cached != &key);
        inner.order.push_back(key);
        Some(value)
    }

    /// Inserts a range, evicting least-recently-used entries to fit the budget.
    pub(crate) fn put(
        &self,
        store: usize,
        path: &Path,
        range: &Range<u64>,
        value: CachedRange,
    ) {
        let size = value.bytes.len();
        let Ok(mut inner) = self.inner.lock() else {
            return;
        };
        if size > inner.budget {
            return;
        }
        let key = key(store, path, range);
        if let Some(old) = inner.entries.insert(key.clone(), Arc::new(value)) {
            inner.bytes = inner.bytes.saturating_sub(old.bytes.len());
            inner.order.retain(|cached| cached != &key);
        }
        inner.order.push_back(key);
        inner.bytes = inner.bytes.saturating_add(size);
        while inner.bytes > inner.budget {
            let Some(oldest) = inner.order.pop_front() else {
                break;
            };
            if let Some(old) = inner.entries.remove(&oldest) {
                inner.bytes = inner.bytes.saturating_sub(old.bytes.len());
            }
        }
    }

    /// Whole-object hit: serves `range` from a cached small data object.
    pub(crate) fn object_range(
        &self,
        store: usize,
        path: &Path,
        range: &Range<u64>,
    ) -> Option<Arc<CachedRange>> {
        let key = (store, path.as_ref().to_string());
        let mut inner = self.inner.lock().ok()?;
        let object = inner.objects.get(&key).cloned()?;
        if range.end > object.bytes.len() as u64 {
            return None;
        }
        inner.object_order.retain(|cached| cached != &key);
        inner.object_order.push_back(key);
        let start = range.start as usize;
        let end = range.end as usize;
        Some(Arc::new(CachedRange {
            bytes: object.bytes.slice(start..end),
            meta: object.meta.clone(),
            attributes: object.attributes.clone(),
        }))
    }

    /// Caches a whole small data object.
    pub(crate) fn put_object(&self, store: usize, path: &Path, object: CachedObject) {
        let size = object.bytes.len();
        let Ok(mut inner) = self.inner.lock() else {
            return;
        };
        if size > inner.object_budget {
            return;
        }
        let key = (store, path.as_ref().to_string());
        if let Some(old) = inner.objects.insert(key.clone(), Arc::new(object)) {
            inner.object_bytes = inner.object_bytes.saturating_sub(old.bytes.len());
            inner.object_order.retain(|cached| cached != &key);
        }
        inner.object_order.push_back(key);
        inner.object_bytes = inner.object_bytes.saturating_add(size);
        while inner.object_bytes > inner.object_budget {
            let Some(oldest) = inner.object_order.pop_front() else {
                break;
            };
            if let Some(old) = inner.objects.remove(&oldest) {
                inner.object_bytes = inner.object_bytes.saturating_sub(old.bytes.len());
            }
        }
    }

    /// Returns a previously learned object size, so a file needs at most one
    /// HEAD probe per process.
    pub(crate) fn object_size(&self, store: usize, path: &Path) -> Option<u64> {
        self.inner
            .lock()
            .ok()?
            .sizes
            .get(&(store, path.as_ref().to_string()))
            .copied()
    }

    /// Remembers an object size learned from a `head` response.
    pub(crate) fn put_object_size(&self, store: usize, path: &Path, size: u64) {
        let Ok(mut inner) = self.inner.lock() else {
            return;
        };
        if inner.sizes.len() >= 4096 {
            inner.sizes.clear();
        }
        inner.sizes.insert((store, path.as_ref().to_string()), size);
    }

    /// Counts how often this process opened the object, so the whole-object
    /// promotion only happens for objects that are opened repeatedly.
    pub(crate) fn note_attempt(&self, store: usize, path: &Path) -> u8 {
        let Ok(mut inner) = self.inner.lock() else {
            return 1;
        };
        if inner.attempts.len() >= 4096 {
            inner.attempts.clear();
        }
        let key = (store, path.as_ref().to_string());
        let count = inner.attempts.entry(key).or_insert(0);
        *count = count.saturating_add(1);
        *count
    }

    /// Cached bytes currently held, for tests and diagnostics.
    #[cfg(test)]
    fn cached_bytes(&self) -> usize {
        self.inner.lock().map(|inner| inner.bytes).unwrap_or(0)
    }
}

fn key(store: usize, path: &Path, range: &Range<u64>) -> CacheKey {
    CacheKey {
        store,
        path: path.as_ref().to_string(),
        start: range.start,
        end: range.end,
    }
}

fn env_bytes(name: &str) -> Option<usize> {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
}

static GLOBAL: OnceLock<Option<Arc<ReadCache>>> = OnceLock::new();

/// The process-wide read cache, or `None` when disabled.
pub(crate) fn global() -> Option<&'static Arc<ReadCache>> {
    GLOBAL
        .get_or_init(|| {
            let budget = env_bytes("LAKESOUL_OBJECT_STORE_READ_CACHE_BYTES")?;
            let max_range = env_bytes("LAKESOUL_OBJECT_STORE_READ_CACHE_RANGE_BYTES")
                .map(|value| value as u64)
                .unwrap_or(DEFAULT_MAX_RANGE_BYTES);
            Some(Arc::new(ReadCache::new(budget, max_range)))
        })
        .as_ref()
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectMeta;

    fn meta() -> ObjectMeta {
        ObjectMeta {
            location: Path::from("a/b.vortex"),
            last_modified: chrono::DateTime::from_timestamp(0, 0).unwrap(),
            size: 1024,
            e_tag: None,
            version: None,
        }
    }

    fn entry(bytes: usize) -> CachedRange {
        CachedRange {
            bytes: Bytes::from(vec![0u8; bytes]),
            meta: meta(),
            attributes: Attributes::default(),
        }
    }

    #[test]
    fn serves_repeated_ranges_and_refreshes_lru() {
        let cache = ReadCache::new(1024 * 1024, 128 * 1024);
        let path = Path::from("a/b.vortex");
        assert!(cache.get(1, &path, &(0..65535)).is_none());
        cache.put(1, &path, &(0..65535), entry(65535));
        let hit = cache.get(1, &path, &(0..65535)).expect("cached range");
        assert_eq!(hit.bytes.len(), 65535);
        // A different range is a different entry.
        assert!(cache.get(1, &path, &(65535..131070)).is_none());
    }

    #[test]
    fn different_stores_never_share_entries() {
        let cache = ReadCache::new(1024 * 1024, 128 * 1024);
        let path = Path::from("a/b.vortex");
        cache.put(1, &path, &(0..1024), entry(1024));
        assert!(cache.get(2, &path, &(0..1024)).is_none());
        assert!(cache.get(1, &path, &(0..1024)).is_some());
    }

    #[test]
    fn evicts_until_the_budget_fits() {
        let cache = ReadCache::new(2048, 128 * 1024);
        let path = Path::from("a/b.vortex");
        cache.put(1, &path, &(0..1024), entry(1024));
        cache.put(1, &path, &(1024..2048), entry(1024));
        assert_eq!(cache.cached_bytes(), 2048);
        cache.put(1, &path, &(2048..3072), entry(1024));
        assert!(cache.cached_bytes() <= 2048);
        assert!(cache.get(1, &path, &(0..1024)).is_none());
    }

    #[test]
    fn whole_object_serves_subranges_and_is_budgeted() {
        let cache = ReadCache::new(1024 * 1024, 128 * 1024);
        let path = Path::from("a/b.vortex");
        assert!(cache.object_range(1, &path, &(0..1024)).is_none());
        cache.put_object(
            1,
            &path,
            CachedObject {
                bytes: Bytes::from(vec![7u8; 4096]),
                meta: meta(),
                attributes: Attributes::default(),
            },
        );
        let hit = cache
            .object_range(1, &path, &(1024..2048))
            .expect("subrange");
        assert_eq!(hit.bytes.len(), 1024);
        assert!(hit.bytes.iter().all(|b| *b == 7));
        assert!(cache.object_range(1, &path, &(0..8192)).is_none());
    }

    #[test]
    fn eligibility_rejects_large_and_empty_ranges() {
        let cache = ReadCache::new(1024 * 1024, 128 * 1024);
        assert!(cache.eligible(&(0..65535)));
        assert!(!cache.eligible(&(0..(128 * 1024 + 1))));
        assert!(!cache.eligible(&(10..10)));
    }
}
