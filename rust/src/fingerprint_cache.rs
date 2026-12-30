// In-memory fingerprint cache for avoiding re-parsing during test runs
//
// This module provides a thread-safe cache that stores parsed fingerprints
// in memory, avoiding the need to re-parse the same files for every test.

use anyhow::Result;
use lru::LruCache;
use parking_lot::RwLock;
use pyo3::prelude::*;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::SystemTime;

use crate::fingerprint::calculate_fingerprint_internal;
use crate::types::Fingerprint;

/// Default maximum cache size (number of fingerprints)
/// Set to 100,000 to support large codebases while limiting memory usage
/// At ~5KB per fingerprint, this caps cache at ~500MB worst case
const DEFAULT_MAX_SIZE: usize = 100_000;

struct CachedFile {
    modified: SystemTime,
    length: u64,
    fingerprint: Arc<Fingerprint>,
}

/// In-memory cache for fingerprints
///
/// This cache stores parsed fingerprints to avoid re-parsing the same files
/// repeatedly during a test run. It's especially effective when multiple tests
/// touch the same source files.
///
/// The cache uses LRU eviction: when the limit is reached, the least recently
/// used entry is automatically evicted on insert.
#[pyclass(unsendable)]
pub struct FingerprintCache {
    cache: RwLock<LruCache<String, CachedFile>>,
    hits: AtomicUsize,
    misses: AtomicUsize,
    max_size: usize,
}

#[pymethods]
impl FingerprintCache {
    /// Create a new cache with default maximum size
    #[new]
    #[pyo3(signature = (max_size=None))]
    pub fn new(max_size: Option<usize>) -> Self {
        let size = max_size.unwrap_or(DEFAULT_MAX_SIZE);
        let cap = NonZeroUsize::new(size).unwrap_or(NonZeroUsize::new(1).unwrap());
        Self {
            cache: RwLock::new(LruCache::new(cap)),
            hits: AtomicUsize::new(0),
            misses: AtomicUsize::new(0),
            max_size: size,
        }
    }

    /// Get a fingerprint from cache or calculate it
    ///
    /// Checks mtime to determine if cached version is still valid.
    pub fn get_or_calculate(&self, path: &str) -> PyResult<Fingerprint> {
        let fingerprint = self
            .get_or_calculate_internal(path)
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(format!("{}", e)))?;
        Ok((*fingerprint).clone())
    }

    /// Clear the cache
    pub fn clear(&self) {
        self.cache.write().clear();
        self.hits.store(0, Ordering::Relaxed);
        self.misses.store(0, Ordering::Relaxed);
    }

    /// Get cache statistics
    pub fn stats(&self) -> (usize, usize, f64) {
        let hits = self.hits.load(Ordering::Relaxed);
        let misses = self.misses.load(Ordering::Relaxed);
        let total = hits + misses;
        let hit_rate = if total > 0 {
            hits as f64 / total as f64
        } else {
            0.0
        };
        (hits, misses, hit_rate)
    }

    /// Get number of cached entries
    pub fn size(&self) -> usize {
        self.cache.read().len()
    }

    /// Get maximum cache size
    pub fn max_size(&self) -> usize {
        self.max_size
    }
}

impl FingerprintCache {
    pub(crate) fn get_or_calculate_internal(&self, path: &str) -> Result<Arc<Fingerprint>> {
        let metadata = std::fs::metadata(path)?;
        let modified = metadata.modified()?;
        let length = metadata.len();
        if let Some(entry) = self.cache.write().get(path) {
            if entry.modified == modified && entry.length == length {
                self.hits.fetch_add(1, Ordering::Relaxed);
                return Ok(Arc::clone(&entry.fingerprint));
            }
        }

        self.misses.fetch_add(1, Ordering::Relaxed);
        let fingerprint = Arc::new(calculate_fingerprint_internal(path)?);
        self.cache.write().put(
            path.to_string(),
            CachedFile {
                modified,
                length,
                fingerprint: Arc::clone(&fingerprint),
            },
        );
        Ok(fingerprint)
    }
}
