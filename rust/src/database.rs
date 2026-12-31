// SQLite database layer with caching
//
// This module provides:
// - SQLite database operations for test executions and fingerprints
// - In-memory caching for hot paths
// - Prepared statement management
// - Concurrent access support (WAL mode + busy timeout)
// - Automatic cleanup of old test executions

use anyhow::{Context, Result};
use parking_lot::{
    MappedRwLockReadGuard, MappedRwLockWriteGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
};
use pyo3::prelude::*;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use crate::cache::Cache;
use crate::types::Fingerprint;

/// Default busy timeout in milliseconds for concurrent access
const BUSY_TIMEOUT_MS: i32 = 30_000; // 30 seconds
const RECORDED_TESTS: &str = "SELECT DISTINCT test_name FROM test_execution";

/// Result of an import or merge operation
#[pyclass]
#[derive(Clone, Debug)]
pub struct ImportResult {
    #[pyo3(get)]
    pub baseline_count: usize,
    #[pyo3(get)]
    pub test_execution_count: usize,
}

type Execution = (String, Vec<Fingerprint>, f64, bool);

/// One consistent, read-only view of a complete baseline before pytest starts.
/// A preflight must never create a database or run a schema migration.
pub(crate) struct SelectionSnapshot {
    pub tests: usize,
    pub hashes: HashMap<String, String>,
}

impl SelectionSnapshot {
    pub fn read(path: &str, required: &HashMap<String, String>) -> Result<Option<Self>> {
        let mut conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let tx = conn.transaction()?;
        let metadata: HashMap<String, String> = tx
            .prepare("SELECT dataid, data FROM metadata")?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<_, _>>()?;
        if required
            .iter()
            .any(|(key, value)| metadata.get(key) != Some(value))
        {
            return Ok(None);
        }
        let Some(nodeids) = metadata.get("baseline_collected_nodeids") else {
            return Ok(None);
        };
        let mut collected: HashSet<String> = serde_json::from_str(nodeids)?;
        let tests = collected.len();
        if tests == 0 {
            return Ok(None);
        }
        let hashes: HashMap<String, String> = tx
            .prepare("SELECT filename, fsha FROM baseline_fp")?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<_, _>>()?;

        // Check set equality without building a second set of every test ID.
        let mut stmt = tx.prepare(RECORDED_TESTS)?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let id = row.get_ref(0)?.as_str()?;
            let file = id.split_once("::").map_or(id, |(file, _)| file);
            if !collected.remove(id) || !hashes.contains_key(file) {
                return Ok(None);
            }
        }
        Ok(collected.is_empty().then_some(Self { tests, hashes }))
    }
}

/// Main database interface for pytest-difftest
///
/// Manages the pytest-difftest SQLite database with optimizations:
/// - WAL mode for concurrent access
/// - Prepared statement caching
/// - Memory-mapped I/O
/// - In-memory cache for frequently accessed data
#[pyclass(unsendable)]
pub struct PytestDiffDatabase {
    conn: RwLock<Option<Connection>>,
    cache: Arc<Cache>,
}

impl PytestDiffDatabase {
    /// Create a new database connection (public Rust API)
    pub fn open(path: &str) -> Result<Self> {
        Self::new_internal(path)
    }

    /// Create a new database connection with optimizations
    fn new_internal(path: &str) -> Result<Self> {
        let path_obj = Path::new(path);

        // Create parent directory if it doesn't exist
        if let Some(parent) = path_obj.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("Failed to create directory: {:?}", parent))?;
        }

        let conn =
            Connection::open(path).with_context(|| format!("Failed to open database: {}", path))?;

        // Set busy timeout FIRST for concurrent access (pytest-xdist compatibility)
        // This makes SQLite retry for up to BUSY_TIMEOUT_MS when database is locked
        conn.busy_timeout(std::time::Duration::from_millis(BUSY_TIMEOUT_MS as u64))
            .context("Failed to set busy timeout")?;

        // Apply performance optimizations
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA cache_size = -64000;
            PRAGMA temp_store = MEMORY;
            PRAGMA mmap_size = 268435456;
            PRAGMA foreign_keys = ON;
            ",
        )
        .context("Failed to set SQLite pragmas")?;

        // Create schema
        Self::create_schema(&conn)?;

        Ok(Self {
            conn: RwLock::new(Some(conn)),
            cache: Arc::new(Cache::new()),
        })
    }

    /// Create database schema if it doesn't exist
    fn create_schema(conn: &Connection) -> Result<()> {
        conn.execute_batch(include_str!("schema.sql"))
            .context("Failed to create database schema")?;
        Ok(())
    }

    fn read_conn(&self) -> Result<MappedRwLockReadGuard<'_, Connection>> {
        RwLockReadGuard::try_map(self.conn.read(), Option::as_ref)
            .ok()
            .context("Database is closed")
    }

    fn write_conn(&self) -> Result<MappedRwLockWriteGuard<'_, Connection>> {
        RwLockWriteGuard::try_map(self.conn.write(), Option::as_mut)
            .ok()
            .context("Database is closed")
    }

    /// Checkpoint the WAL and release the file handle even if Python keeps the object.
    pub fn close_and_checkpoint(&self) -> Result<()> {
        let Some(conn) = self.conn.write().take() else {
            return Ok(());
        };
        self.cache.clear();
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .context("Failed to checkpoint WAL")?;
        conn.close()
            .map_err(|(_, error)| error)
            .context("Failed to close database")
    }

    /// Store or retrieve fingerprint ID (used in tests)
    #[cfg(test)]
    fn get_or_create_fingerprint(&self, fp: &Fingerprint) -> Result<i64> {
        let conn = self.write_conn()?;

        // Serialize checksums to blob
        let checksums_blob = serialize_checksums(&fp.checksums);

        // Try to find existing fingerprint
        let existing_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM file_fp
                 WHERE filename = ?1 AND fsha = ?2 AND method_checksums = ?3",
                params![&fp.filename, &fp.file_hash, checksums_blob],
                |row| row.get(0),
            )
            .optional()
            .context("Failed to query fingerprint")?;

        if let Some(id) = existing_id {
            Ok(id)
        } else {
            // Insert new fingerprint
            conn.execute(
                "INSERT INTO file_fp (filename, method_checksums, mtime, fsha)
                 VALUES (?1, ?2, ?3, ?4)",
                params![&fp.filename, checksums_blob, fp.mtime, &fp.file_hash],
            )
            .context("Failed to insert fingerprint")?;

            Ok(conn.last_insert_rowid())
        }
    }

    /// Get stored fingerprint for a file (public Rust API)
    pub fn get_fingerprint_rust(&self, filename: &str) -> Result<Option<Fingerprint>> {
        self.get_fingerprint_internal(filename)
    }

    /// Get baseline fingerprint for a file (public Rust API)
    pub fn get_baseline_fingerprint_rust(&self, filename: &str) -> Result<Option<Fingerprint>> {
        self.get_baseline_fingerprint_internal(filename)
    }

    /// Get stored fingerprint from database, bypassing cache
    /// This should be used for change detection to ensure we get the latest stored value
    pub fn get_fingerprint_no_cache(&self, filename: &str) -> Result<Option<Fingerprint>> {
        let conn = self.read_conn()?;

        conn.query_row(
            "SELECT filename, method_checksums, mtime, fsha
                 FROM file_fp
                 WHERE filename = ?1
                 ORDER BY id DESC
                 LIMIT 1",
            params![filename],
            |row| {
                let checksums_blob: Vec<u8> = row.get(1)?;
                let checksums = deserialize_checksums(&checksums_blob);

                Ok(Fingerprint {
                    filename: row.get(0)?,
                    checksums,
                    mtime: row.get(2)?,
                    file_hash: row.get(3)?,
                    blocks: None,
                })
            },
        )
        .optional()
        .context("Failed to query fingerprint")
    }

    /// Get stored fingerprint for a file (if exists)
    fn get_fingerprint_internal(&self, filename: &str) -> Result<Option<Fingerprint>> {
        // Check cache first
        let path = Path::new(filename).to_path_buf();
        if let Some(cached) = self.cache.get_fingerprint(&path) {
            return Ok(Some(cached));
        }

        let conn = self.read_conn()?;

        let result = conn
            .query_row(
                "SELECT filename, method_checksums, mtime, fsha
                 FROM file_fp
                 WHERE filename = ?1
                 ORDER BY id DESC
                 LIMIT 1",
                params![filename],
                |row| {
                    let checksums_blob: Vec<u8> = row.get(1)?;
                    let checksums = deserialize_checksums(&checksums_blob);

                    Ok(Fingerprint {
                        filename: row.get(0)?,
                        checksums,
                        mtime: row.get(2)?,
                        file_hash: row.get(3)?,
                        blocks: None,
                    })
                },
            )
            .optional()
            .context("Failed to query fingerprint")?;

        // Cache if found
        if let Some(ref fp) = result {
            self.cache.insert_fingerprint(path, fp.clone());
        }

        Ok(result)
    }
}

#[pymethods]
impl PytestDiffDatabase {
    #[new]
    fn new(path: &str) -> PyResult<Self> {
        Self::new_internal(path).map_err(|e| {
            pyo3::exceptions::PyIOError::new_err(format!("Failed to open database: {}", e))
        })
    }

    /// Save a test execution record with its fingerprints
    ///
    /// # Arguments
    /// * `test_name` - pytest node ID (e.g., "test_module.py::test_function")
    /// * `fingerprints` - List of file fingerprints the test touched
    /// * `duration` - Test execution time in seconds
    /// * `failed` - Whether the test failed
    /// * `python_version` - Python version string (e.g., "3.12.0")
    #[pyo3(signature = (test_name, fingerprints, duration, failed, python_version = "3.12"))]
    fn save_test_execution(
        &mut self,
        test_name: &str,
        fingerprints: Vec<Fingerprint>,
        duration: f64,
        failed: bool,
        python_version: &str,
    ) -> PyResult<()> {
        self.save_test_execution_internal(test_name, fingerprints, duration, failed, python_version)
            .map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "Failed to save test execution: {}",
                    e
                ))
            })
    }

    /// Store one worker batch atomically, sharing fingerprint lookups across tests.
    #[pyo3(signature = (executions, python_version = "3.12"))]
    fn save_test_executions(
        &mut self,
        executions: Vec<Execution>,
        python_version: &str,
    ) -> PyResult<()> {
        self.save_test_executions_internal(&executions, python_version)
            .map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "Failed to save test executions: {e:#}"
                ))
            })
    }

    /// Keep only executions valid for this shard and interpreter.
    fn retain_test_executions(
        &mut self,
        valid_nodeids: Vec<String>,
        python_version: &str,
    ) -> PyResult<()> {
        self.retain_test_executions_internal(&valid_nodeids, python_version)
            .map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "Failed to retain test executions: {e:#}"
                ))
            })
    }

    /// Get list of tests affected by changed blocks
    ///
    /// # Arguments
    /// * `changed_blocks` - Map of filename -> list of changed checksums
    ///
    /// # Returns
    /// * List of test names that should be run
    fn get_affected_tests(
        &self,
        changed_blocks: HashMap<String, Vec<i32>>,
    ) -> PyResult<Vec<String>> {
        self.get_affected_tests_internal(changed_blocks)
            .map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "Failed to get affected tests: {}",
                    e
                ))
            })
    }

    /// Get all test names that have recorded executions in the current environment
    fn get_recorded_tests(&self) -> PyResult<Vec<String>> {
        self.get_recorded_tests_internal().map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!(
                "Failed to get recorded tests: {}",
                e
            ))
        })
    }

    /// Include observed dependencies in excluded directories, where the normal
    /// source walk cannot detect edits. Ignore unused fingerprints of old runs.
    fn untracked_files(&self, observed: HashSet<String>) -> PyResult<Vec<String>> {
        self.untracked_files_internal(observed)
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))
    }

    /// Get stored fingerprint for a file
    fn get_fingerprint(&self, filename: &str) -> PyResult<Option<Fingerprint>> {
        self.get_fingerprint_internal(filename).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("Failed to get fingerprint: {}", e))
        })
    }

    /// Clear all cached data
    fn clear_cache(&self) -> PyResult<()> {
        self.cache.clear();
        Ok(())
    }

    /// Get database statistics
    fn get_stats(&self) -> PyResult<HashMap<String, i64>> {
        self.get_stats_internal().map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("Failed to get stats: {}", e))
        })
    }

    /// Save baseline fingerprint for a file
    ///
    /// This stores the "known good" state that change detection compares against.
    /// Replaces any existing baseline for the file.
    fn save_baseline_fingerprint(&mut self, fingerprint: Fingerprint) -> PyResult<()> {
        self.save_baseline_fingerprint_internal(fingerprint)
            .map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "Failed to save baseline fingerprint: {}",
                    e
                ))
            })
    }

    /// Get baseline fingerprint for a file
    fn get_baseline_fingerprint(&self, filename: &str) -> PyResult<Option<Fingerprint>> {
        self.get_baseline_fingerprint_internal(filename)
            .map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "Failed to get baseline fingerprint: {}",
                    e
                ))
            })
    }

    /// Clear all baseline fingerprints
    fn clear_baseline(&mut self) -> PyResult<()> {
        let conn = self
            .write_conn()
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
        conn.execute("DELETE FROM baseline_fp", []).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("Failed to clear baseline: {}", e))
        })?;
        Ok(())
    }

    /// Import baseline and test execution data from another database file using ATTACH DATABASE.
    ///
    /// Bulk-copies `baseline_fp`, `environment`, `file_fp`, `test_execution`, and
    /// `test_execution_file_fp` rows from `source_db_path` into the local database,
    /// replacing any existing data. Returns an `ImportResult` with counts.
    fn import_baseline_from(&mut self, source_db_path: &str) -> PyResult<ImportResult> {
        self.import_baseline_from_internal(source_db_path)
            .map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "Failed to import baseline: {}",
                    e
                ))
            })
    }

    /// Merge baseline and test execution data from another database file using ATTACH DATABASE.
    ///
    /// Unlike `import_baseline_from`, this does NOT clear existing baselines first.
    /// Uses INSERT OR REPLACE to accumulate baselines from multiple sources,
    /// allowing incremental merging of databases from parallel CI jobs.
    /// Returns an `ImportResult` with counts.
    fn merge_baseline_from(&mut self, source_db_path: &str) -> PyResult<ImportResult> {
        self.merge_baseline_from_internal(source_db_path)
            .map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "Failed to merge baseline: {}",
                    e
                ))
            })
    }

    /// Read a metadata value from an external database file without importing it.
    ///
    /// Useful for checking metadata (e.g., baseline_commit) before merging.
    fn get_external_metadata(&self, source_db_path: &str, key: &str) -> PyResult<Option<String>> {
        self.get_external_metadata_internal(source_db_path, key)
            .map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "Failed to get external metadata: {}",
                    e
                ))
            })
    }

    /// Store a metadata key-value pair (INSERT OR REPLACE)
    fn set_metadata(&self, key: &str, value: &str) -> PyResult<()> {
        self.set_metadata_internal(key, value).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("Failed to set metadata: {}", e))
        })
    }

    /// Retrieve a metadata value by key, or None if not found
    fn get_metadata(&self, key: &str) -> PyResult<Option<String>> {
        self.get_metadata_internal(key).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("Failed to get metadata: {}", e))
        })
    }

    /// Get filenames that a test depends on (via test_execution_file_fp)
    fn get_test_dependencies(&self, test_name: &str) -> PyResult<Vec<String>> {
        self.get_test_dependencies_internal(test_name).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!(
                "Failed to get test dependencies: {}",
                e
            ))
        })
    }

    /// Get test names that depend on a file (via test_execution_file_fp)
    fn get_file_dependents(&self, filename: &str) -> PyResult<Vec<String>> {
        self.get_file_dependents_internal(filename).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!(
                "Failed to get file dependents: {}",
                e
            ))
        })
    }

    /// Close the database and checkpoint WAL to remove -wal and -shm files
    fn close(&self) -> PyResult<()> {
        self.close_and_checkpoint()
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(format!("{e:#}")))
    }
}

// Internal implementation methods
impl PytestDiffDatabase {
    fn save_test_execution_internal(
        &mut self,
        test_name: &str,
        fingerprints: Vec<Fingerprint>,
        duration: f64,
        failed: bool,
        python_version: &str,
    ) -> Result<()> {
        self.save_test_executions_internal(
            &[(test_name.to_owned(), fingerprints, duration, failed)],
            python_version,
        )
    }

    fn save_test_executions_internal(
        &mut self,
        executions: &[Execution],
        python_version: &str,
    ) -> Result<()> {
        if executions.is_empty() {
            return Ok(());
        }
        let mut conn = self.write_conn()?;
        // Take the writer lock before looking up the environment. Two workers can
        // otherwise both see an empty table and race to insert the first row.
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT OR IGNORE INTO environment (environment_name, system_packages, python_version)
             VALUES ('default', '', ?1)",
            [python_version],
        )?;
        let env_id: i64 = tx.query_row(
            "SELECT id FROM environment
             WHERE environment_name = 'default' AND system_packages = '' AND python_version = ?1",
            [python_version],
            |row| row.get(0),
        )?;

        {
            let mut delete = tx.prepare_cached(
                "DELETE FROM test_execution WHERE environment_id = ?1 AND test_name = ?2",
            )?;
            let mut insert = tx.prepare_cached(
                "INSERT INTO test_execution (environment_id, test_name, duration, failed, forced)
                 VALUES (?1, ?2, ?3, ?4, 0)",
            )?;
            let mut lookup = tx.prepare_cached(
                "SELECT id FROM file_fp WHERE filename = ?1 AND fsha = ?2 AND method_checksums = ?3",
            )?;
            let mut insert_fp = tx.prepare_cached(
                "INSERT INTO file_fp (filename, fsha, method_checksums, mtime)
                 VALUES (?1, ?2, ?3, ?4)",
            )?;
            let mut link = tx.prepare_cached(
                "INSERT INTO test_execution_file_fp (test_execution_id, fingerprint_id)
                 VALUES (?1, ?2)",
            )?;

            // Borrow keys from the batch. IDs are only valid for this transaction.
            let mut ids = HashMap::new();
            for (name, fingerprints, duration, failed) in executions {
                delete.execute(params![env_id, name])?;
                let execution_id = insert.insert(params![env_id, name, duration, failed])?;
                for fp in fingerprints {
                    let key = (&fp.filename, &fp.file_hash, &fp.checksums);
                    let id = match ids.entry(key) {
                        std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            let blob = serialize_checksums(&fp.checksums);
                            let existing: Option<i64> = lookup
                                .query_row(params![fp.filename, fp.file_hash, blob], |row| {
                                    row.get(0)
                                })
                                .optional()?;
                            let id = match existing {
                                Some(id) => id,
                                None => insert_fp.insert(params![
                                    fp.filename,
                                    fp.file_hash,
                                    blob,
                                    fp.mtime
                                ])?,
                            };
                            *entry.insert(id)
                        }
                    };
                    link.execute(params![execution_id, id])?;
                }
            }
        }
        tx.commit()?;
        self.cache.clear();
        Ok(())
    }

    fn retain_test_executions_internal(
        &mut self,
        valid_nodeids: &[String],
        python_version: &str,
    ) -> Result<()> {
        let mut conn = self.write_conn()?;
        let tx = conn.transaction()?;
        // Cascades clear stale executions and their dependency links. A shard
        // must never overwrite another shard's newer result with a cached row.
        let environments = tx.execute(
            "DELETE FROM environment WHERE environment_name IS NOT 'default'
             OR system_packages IS NOT '' OR python_version IS NOT ?1",
            [python_version],
        )?;
        // One array parameter avoids SQLite's bound-variable limit on large suites.
        let tests = tx.execute(
            "DELETE FROM test_execution WHERE test_name NOT IN (SELECT value FROM json_each(?1))",
            [serde_json::to_string(valid_nodeids)?],
        )?;
        if environments > 0 || tests > 0 {
            Self::remove_orphan_fingerprints(&tx)?;
        }
        tx.commit()?;
        self.cache.clear();
        Ok(())
    }

    fn remove_orphan_fingerprints(conn: &Connection) -> Result<()> {
        conn.execute(
            "DELETE FROM file_fp WHERE NOT EXISTS (
                 SELECT 1 FROM test_execution_file_fp WHERE fingerprint_id = file_fp.id
             )",
            [],
        )?;
        Ok(())
    }

    fn get_affected_tests_internal(
        &self,
        changed_blocks: HashMap<String, Vec<i32>>,
    ) -> Result<Vec<String>> {
        let conn = self.read_conn()?;
        let snapshot = conn.unchecked_transaction()?;
        // Match each distinct fingerprint once, before expanding it to all the
        // tests that used it. Bind one filename at a time to avoid SQLite's
        // variable limit and large temporary DISTINCT tables on broad changes.
        let mut files = snapshot
            .prepare_cached("SELECT id, method_checksums FROM file_fp WHERE filename = ?1")?;
        let mut dependents = snapshot.prepare_cached(
            "SELECT test_execution_id FROM test_execution_file_fp WHERE fingerprint_id = ?1",
        )?;
        let mut ids = HashSet::new();
        for (filename, checksums) in changed_blocks {
            let changed: HashSet<_> = checksums.into_iter().collect();
            let mut fingerprints = files.query([&filename])?;
            while let Some(fp) = fingerprints.next()? {
                let (blocks, tail) = fp.get_ref(1)?.as_blob()?.as_chunks::<4>();
                anyhow::ensure!(tail.is_empty(), "Invalid checksum data for {filename}");
                if !blocks
                    .iter()
                    .any(|b| changed.contains(&i32::from_le_bytes(*b)))
                {
                    continue;
                }
                let mut tests = dependents.query([fp.get::<_, i64>(0)?])?;
                while let Some(test) = tests.next()? {
                    ids.insert(test.get::<_, i64>(0)?);
                }
            }
        }

        // Test names are often long parametrized node IDs. Read each once
        // regardless of the number of matching dependencies.
        let mut names =
            snapshot.prepare_cached("SELECT test_name FROM test_execution WHERE id = ?1")?;
        let mut result = Vec::with_capacity(ids.len());
        for id in ids {
            result.push(names.query_row([id], |row| row.get::<_, String>(0))?);
        }
        result.sort_unstable();
        result.dedup();
        Ok(result)
    }

    fn get_recorded_tests_internal(&self) -> Result<Vec<String>> {
        let conn = self.read_conn()?;
        let mut stmt = conn.prepare(RECORDED_TESTS)?;
        let rows = stmt.query_map([], |row| row.get(0))?;
        let mut tests: Vec<String> = rows.collect::<std::result::Result<_, _>>()?;
        tests.sort();
        Ok(tests)
    }

    fn untracked_files_internal(&self, mut observed: HashSet<String>) -> Result<Vec<String>> {
        let conn = self.read_conn()?;
        let mut stmt = conn.prepare(
            "SELECT DISTINCT fp.filename FROM file_fp fp
             WHERE NOT EXISTS (SELECT 1 FROM baseline_fp b WHERE b.filename = fp.filename)
             AND EXISTS (SELECT 1 FROM test_execution_file_fp l WHERE l.fingerprint_id = fp.id)",
        )?;
        for row in stmt.query_map([], |row| row.get::<_, String>(0))? {
            observed.insert(row?);
        }
        let mut stmt = conn.prepare("SELECT filename FROM baseline_fp")?;
        for row in stmt.query_map([], |row| row.get::<_, String>(0))? {
            observed.remove(&row?);
        }
        let mut result: Vec<_> = observed.into_iter().collect();
        result.sort_unstable();
        Ok(result)
    }

    fn get_stats_internal(&self) -> Result<HashMap<String, i64>> {
        let conn = self.read_conn()?;
        let mut stats = HashMap::new();

        // Count tests
        let test_count: i64 =
            conn.query_row("SELECT COUNT(*) FROM test_execution", [], |row| row.get(0))?;
        stats.insert("test_count".to_string(), test_count);

        // Count files
        let file_count: i64 =
            conn.query_row("SELECT COUNT(DISTINCT filename) FROM file_fp", [], |row| {
                row.get(0)
            })?;
        stats.insert("file_count".to_string(), file_count);

        // Count fingerprints
        let fp_count: i64 = conn.query_row("SELECT COUNT(*) FROM file_fp", [], |row| row.get(0))?;
        stats.insert("fingerprint_count".to_string(), fp_count);

        // Count baselines
        let baseline_count: i64 =
            conn.query_row("SELECT COUNT(*) FROM baseline_fp", [], |row| row.get(0))?;
        stats.insert("baseline_count".to_string(), baseline_count);

        Ok(stats)
    }

    pub fn save_baseline_fingerprint_internal(&mut self, fp: Fingerprint) -> Result<()> {
        let conn = self.write_conn()?;
        let checksums_blob = serialize_checksums(&fp.checksums);

        // Use INSERT OR REPLACE to update existing baseline
        conn.execute(
            "INSERT OR REPLACE INTO baseline_fp (filename, method_checksums, mtime, fsha)
             VALUES (?1, ?2, ?3, ?4)",
            params![&fp.filename, checksums_blob, fp.mtime, &fp.file_hash],
        )
        .context("Failed to save baseline fingerprint")?;

        Ok(())
    }

    /// Batch save multiple baseline fingerprints in a single transaction
    pub fn save_baseline_fingerprints_batch(
        &mut self,
        fingerprints: Vec<Fingerprint>,
        deleted: &[String],
    ) -> Result<usize> {
        let mut conn = self.write_conn()?;

        // Start transaction
        let tx = conn.transaction()?;

        let count = fingerprints.len();
        {
            let mut remove = tx.prepare("DELETE FROM baseline_fp WHERE filename = ?1")?;
            for filename in deleted {
                remove.execute([filename])?;
            }
            let mut insert = tx.prepare(
                "INSERT OR REPLACE INTO baseline_fp (filename, method_checksums, mtime, fsha)
                 VALUES (?1, ?2, ?3, ?4)",
            )?;
            for fp in fingerprints {
                insert.execute(params![
                    fp.filename,
                    serialize_checksums(&fp.checksums),
                    fp.mtime,
                    fp.file_hash
                ])?;
            }
        }
        // Replacing test executions leaves unused fingerprints. Sweep once per
        // baseline, never once per test.
        Self::remove_orphan_fingerprints(&tx)?;
        tx.commit()?;
        self.cache.clear();
        Ok(count)
    }

    /// Check if a table exists in the attached source database.
    /// Used for backward compatibility with older databases that may not have
    /// test execution tables.
    fn source_table_exists(conn: &Connection, table_name: &str) -> Result<bool> {
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM source_db.sqlite_master WHERE type='table' AND name=?1",
                params![table_name],
                |row| row.get(0),
            )
            .context("Failed to check source table existence")?;
        Ok(count > 0)
    }

    /// Merge metadata from attached source_db into the main database.
    ///
    /// Keep all collected node IDs so a failed test in an earlier shard is
    /// still retried even when other tests in the same file passed.
    fn merge_metadata(conn: &Connection) -> Result<()> {
        let mut stmt = conn.prepare(
            "SELECT src.dataid, src.data, dst.data FROM source_db.metadata src
             LEFT JOIN metadata dst USING (dataid)
             WHERE src.dataid != 'baseline_commit'",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;

        for (key, incoming, existing) in rows {
            let value = match (key.as_str(), existing) {
                ("baseline_shared_blocks", Some(current)) => {
                    type Shared =
                        std::collections::BTreeMap<String, std::collections::BTreeSet<i32>>;
                    let mut blocks: Shared = serde_json::from_str(&current)?;
                    for (file, sums) in serde_json::from_str::<Shared>(&incoming)? {
                        blocks.entry(file).or_default().extend(sums);
                    }
                    serde_json::to_string(&blocks)?
                }
                (
                    "baseline_scope"
                    | "baseline_collected_nodeids"
                    | "baseline_failed_nodeids"
                    | "baseline_partial_files"
                    | "baseline_untracked_files"
                    | "baseline_shared_files",
                    Some(current),
                ) => Self::union_json_arrays(&current, &incoming)?,
                _ => incoming,
            };
            conn.execute(
                "INSERT OR REPLACE INTO metadata (dataid, data) VALUES (?1, ?2)",
                params![key, value],
            )
            .with_context(|| format!("Failed to merge metadata key {key}"))?;
        }
        Ok(())
    }

    /// Parse two JSON arrays of strings and return their sorted union as JSON.
    fn union_json_arrays(a: &str, b: &str) -> Result<String> {
        let mut set: HashSet<String> = serde_json::from_str(a)?;
        set.extend(serde_json::from_str::<Vec<String>>(b)?);

        let mut merged: Vec<String> = set.into_iter().collect();
        merged.sort();
        Ok(serde_json::to_string(&merged)?)
    }

    /// Keep fingerprints, metadata and dependencies in one snapshot. The
    /// transaction must finish before DETACH, even if a source table is invalid.
    fn with_source_db(
        &mut self,
        source_db_path: &str,
        copy: impl FnOnce(&Connection) -> Result<ImportResult>,
    ) -> Result<ImportResult> {
        if !Path::new(source_db_path).is_file() {
            anyhow::bail!("Source database does not exist: {}", source_db_path);
        }
        let mut conn = self.write_conn()?;
        conn.execute("ATTACH DATABASE ?1 AS source_db", [source_db_path])
            .with_context(|| format!("Failed to attach source database: {}", source_db_path))?;
        let result = (|| {
            let tx = conn.transaction()?;
            let counts = copy(&tx)?;
            tx.commit()?;
            Ok(counts)
        })();
        self.cache.clear();
        conn.execute("DETACH DATABASE source_db", [])
            .context("Failed to detach source database")?;
        result
    }

    fn import_baseline_from_internal(&mut self, source_db_path: &str) -> Result<ImportResult> {
        self.with_source_db(source_db_path, |conn| {
            // Older snapshots can lack test execution data. Never retain the
            // previous snapshot's dependencies or metadata in that case.
            conn.execute_batch(
                "DELETE FROM baseline_fp;
                 DELETE FROM metadata;
                 DELETE FROM test_execution_file_fp;
                 DELETE FROM test_execution;
                 DELETE FROM file_fp;
                 DELETE FROM environment;",
            )?;
            let baseline_count = conn
                .execute(
                    "INSERT INTO baseline_fp (filename, method_checksums, mtime, fsha, created_at)
                 SELECT filename, method_checksums, mtime, fsha, created_at
                 FROM source_db.baseline_fp",
                    [],
                )
                .context("Failed to copy baselines from source")?;

            if Self::source_table_exists(conn, "metadata")? {
                conn.execute(
                    "INSERT INTO metadata (dataid, data)
                     SELECT dataid, data FROM source_db.metadata",
                    [],
                )
                .context("Failed to copy metadata from source")?;
            }

            // Copy test execution data if source has those tables (backward compat)
            let test_execution_count = if Self::source_table_exists(conn, "test_execution")? {
                // Copy source IDs directly (no collision since we cleared everything)
                conn.execute(
                        "INSERT INTO environment (id, environment_name, system_packages, python_version)
                         SELECT id, environment_name, system_packages, python_version
                         FROM source_db.environment",
                        [],
                    )
                    .context("Failed to copy environment from source")?;

                conn.execute(
                    "INSERT INTO file_fp (id, filename, method_checksums, mtime, fsha)
                         SELECT id, filename, method_checksums, mtime, fsha
                         FROM source_db.file_fp",
                    [],
                )
                .context("Failed to copy file_fp from source")?;

                let te_count = conn
                        .execute(
                            "INSERT INTO test_execution (id, environment_id, test_name, duration, failed, forced)
                             SELECT id, environment_id, test_name, duration, failed, forced
                             FROM source_db.test_execution",
                            [],
                        )
                        .context("Failed to copy test_execution from source")?;

                conn.execute(
                    "INSERT INTO test_execution_file_fp (test_execution_id, fingerprint_id)
                         SELECT test_execution_id, fingerprint_id
                         FROM source_db.test_execution_file_fp",
                    [],
                )
                .context("Failed to copy test_execution_file_fp from source")?;

                te_count
            } else {
                0
            };

            Ok(ImportResult {
                baseline_count,
                test_execution_count,
            })
        })
    }

    /// Validate the two snapshots and return their common revision, if known.
    fn checked_merge_commit(conn: &Connection, source_has_metadata: bool) -> Result<String> {
        let metadata = |key: &str| -> Result<(Option<String>, Option<String>)> {
            let current = conn
                .query_row("SELECT data FROM metadata WHERE dataid = ?1", [key], |r| {
                    r.get(0)
                })
                .optional()?;
            let incoming = if source_has_metadata {
                conn.query_row(
                    "SELECT data FROM source_db.metadata WHERE dataid = ?1",
                    [key],
                    |r| r.get(0),
                )
                .optional()?
            } else {
                None
            };
            Ok((current, incoming))
        };

        let (current, incoming) = metadata("baseline_format")?;
        anyhow::ensure!(
            current.as_deref() != Some("building") && incoming.as_deref() != Some("building"),
            "Cannot merge a baseline that is still building"
        );
        let empty: bool = conn.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM metadata) AND NOT EXISTS(SELECT 1 FROM baseline_fp)
             AND NOT EXISTS(SELECT 1 FROM test_execution)",
            [],
            |r| r.get(0),
        )?;
        let (commit, incoming_commit) = metadata("baseline_commit")?;
        if empty {
            return Ok(incoming_commit.unwrap_or_default());
        }
        anyhow::ensure!(
            current == incoming,
            "Incompatible baseline formats: {current:?} and {incoming:?}"
        );
        let (python, incoming_python) = metadata("baseline_python")?;
        anyhow::ensure!(python == incoming_python, "Incompatible Python versions");
        let (watch, incoming_watch) = metadata("watch_digest")?;
        anyhow::ensure!(watch == incoming_watch, "Incompatible watch_digest values");

        // Legacy snapshots without a revision supported replacing a single file.
        // For sharded snapshots a replacement would silently invalidate dependencies.
        let common = commit
            .filter(|value| Some(value) == incoming_commit.as_ref())
            .unwrap_or_default();
        if current.is_some() || !common.is_empty() {
            let conflict: Option<String> = conn.query_row(
                "SELECT src.filename FROM source_db.baseline_fp src
                 JOIN baseline_fp dst USING (filename)
                 WHERE src.fsha != dst.fsha OR src.method_checksums != dst.method_checksums LIMIT 1",
                [], |r| r.get(0),
            ).optional()?;
            if let Some(filename) = conflict {
                anyhow::bail!("Conflicting baseline fingerprints for {filename}");
            }
        }
        Ok(common)
    }

    fn merge_baseline_from_internal(&mut self, source_db_path: &str) -> Result<ImportResult> {
        self.with_source_db(source_db_path, |conn| {
            let source_has_metadata = Self::source_table_exists(conn, "metadata")?;
            let commit = Self::checked_merge_commit(conn, source_has_metadata)?;
            let baseline_count = conn
                .execute(
                    "INSERT OR REPLACE INTO baseline_fp (filename, method_checksums, mtime, fsha, created_at)
                     SELECT filename, method_checksums, mtime, fsha, created_at
                     FROM source_db.baseline_fp",
                    [],
                )
                .context("Failed to merge baselines from source")?;

            if source_has_metadata {
                Self::merge_metadata(conn)?;
            }
            // A shard's invocation cannot describe the aggregate collection.
            conn.execute("DELETE FROM metadata WHERE dataid = 'baseline_request'", [])?;
            // Keep an explicit empty revision for mixed or unversioned inputs.
            // A later merge must not assign a revision to the entire aggregate.
            conn.execute(
                "INSERT OR REPLACE INTO metadata (dataid, data) VALUES ('baseline_commit', ?1)",
                [commit],
            )?;

            // Merge test execution data if source has those tables (backward compat)
            let test_execution_count = if Self::source_table_exists(conn, "test_execution")? {
                // 1. Merge environments (natural key: name+packages+version)
                conn.execute(
                    "INSERT OR IGNORE INTO environment (environment_name, system_packages, python_version)
                     SELECT environment_name, system_packages, python_version
                     FROM source_db.environment",
                    [],
                )
                .context("Failed to merge environment from source")?;

                // 2. Merge file fingerprints (natural key: filename+fsha+checksums)
                conn.execute(
                    "INSERT OR IGNORE INTO file_fp (filename, method_checksums, mtime, fsha)
                     SELECT filename, method_checksums, mtime, fsha
                     FROM source_db.file_fp",
                    [],
                )
                .context("Failed to merge file_fp from source")?;

                // 3. Build temp ID mapping tables for efficient cross-DB remapping
                conn.execute_batch(
                    "CREATE TEMP TABLE _env_map AS
                     SELECT se.id AS src, e.id AS dst
                     FROM source_db.environment se
                     JOIN environment e ON e.environment_name = se.environment_name
                         AND e.system_packages = se.system_packages
                         AND e.python_version = se.python_version;

                     CREATE TEMP TABLE _fp_map AS
                     SELECT sfp.id AS src, fp.id AS dst
                     FROM source_db.file_fp sfp
                     JOIN file_fp fp ON fp.filename = sfp.filename
                         AND fp.fsha = sfp.fsha
                         AND fp.method_checksums = sfp.method_checksums;

                     CREATE INDEX _fp_map_src ON _fp_map(src)",
                )
                .context("Failed to create ID mapping tables")?;

                // Cascade removes dependency links for replaced executions only.
                conn.execute(
                    "DELETE FROM test_execution WHERE (test_name, environment_id) IN (
                         SELECT ste.test_name, em.dst FROM source_db.test_execution ste
                         JOIN _env_map em ON ste.environment_id = em.src)",
                    [],
                )?;
                // 4. Compute ID offset so source test_execution IDs can be
                //    remapped via simple arithmetic (avoids building _te_map)
                let offset: i64 = conn
                    .query_row(
                        "SELECT COALESCE(MAX(id), 0) FROM test_execution",
                        [],
                        |row| row.get(0),
                    )
                    .context("Failed to get test_execution ID offset")?;

                // 5. Insert test executions with explicit remapped IDs
                let te_count = conn
                    .execute(
                        "INSERT INTO test_execution (id, environment_id, test_name, duration, failed, forced)
                         SELECT ste.id + ?1, em.dst, ste.test_name, ste.duration, ste.failed, ste.forced
                         FROM source_db.test_execution ste
                         JOIN _env_map em ON ste.environment_id = em.src",
                        params![offset],
                    )
                    .context("Failed to merge test_execution from source")?;

                // 6. Insert junction rows: offset arithmetic for test_execution_id,
                //    _fp_map lookup for fingerprint_id (single 2-table join)
                conn.execute(
                    "INSERT INTO test_execution_file_fp (test_execution_id, fingerprint_id)
                     SELECT steff.test_execution_id + ?1, fpm.dst
                     FROM source_db.test_execution_file_fp steff
                     JOIN _fp_map fpm ON steff.fingerprint_id = fpm.src",
                    params![offset],
                )
                .context("Failed to merge test_execution_file_fp from source")?;

                conn.execute_batch("DROP TABLE _env_map; DROP TABLE _fp_map;")?;
                te_count
            } else {
                0
            };
            Ok(ImportResult {
                baseline_count,
                test_execution_count,
            })
        })
    }

    fn get_external_metadata_internal(
        &self,
        source_db_path: &str,
        key: &str,
    ) -> Result<Option<String>> {
        // Verify source file exists
        if !Path::new(source_db_path).exists() {
            anyhow::bail!("Source database does not exist: {}", source_db_path);
        }

        // ATTACH requires a write lock
        let conn = self.write_conn()?;

        // Attach the source database
        conn.execute("ATTACH DATABASE ?1 AS source_db", params![source_db_path])
            .with_context(|| format!("Failed to attach source database: {}", source_db_path))?;

        let result = conn
            .query_row(
                "SELECT data FROM source_db.metadata WHERE dataid = ?1",
                params![key],
                |row| row.get(0),
            )
            .optional()
            .context("Failed to query external metadata");

        // Always detach
        conn.execute("DETACH DATABASE source_db", [])
            .context("Failed to detach source database")?;

        result
    }

    fn set_metadata_internal(&self, key: &str, value: &str) -> Result<()> {
        let conn = self.write_conn()?;
        conn.execute(
            "INSERT OR REPLACE INTO metadata (dataid, data) VALUES (?1, ?2)",
            params![key, value],
        )
        .context("Failed to set metadata")?;
        Ok(())
    }

    fn get_metadata_internal(&self, key: &str) -> Result<Option<String>> {
        let conn = self.read_conn()?;
        conn.query_row(
            "SELECT data FROM metadata WHERE dataid = ?1",
            params![key],
            |row| row.get(0),
        )
        .optional()
        .context("Failed to get metadata")
    }

    fn get_test_dependencies_internal(&self, test_name: &str) -> Result<Vec<String>> {
        let conn = self.read_conn()?;
        let mut stmt = conn.prepare(
            "SELECT DISTINCT fp.filename
             FROM test_execution te
             JOIN test_execution_file_fp teff ON te.id = teff.test_execution_id
             JOIN file_fp fp ON teff.fingerprint_id = fp.id
             WHERE te.test_name = ?1
             ORDER BY fp.filename",
        )?;
        let rows = stmt.query_map(params![test_name], |row| row.get(0))?;
        let files: Vec<String> = rows.collect::<std::result::Result<_, _>>()?;
        Ok(files)
    }

    fn get_file_dependents_internal(&self, filename: &str) -> Result<Vec<String>> {
        let conn = self.read_conn()?;
        let mut stmt = conn.prepare(
            "SELECT DISTINCT te.test_name
             FROM test_execution te
             JOIN test_execution_file_fp teff ON te.id = teff.test_execution_id
             JOIN file_fp fp ON teff.fingerprint_id = fp.id
             WHERE fp.filename IN (?1, ?2)
             ORDER BY te.test_name",
        )?;
        // Also inspect snapshots written with Windows separators by older versions.
        let rows = stmt.query_map(
            params![filename.replace('\\', "/"), filename.replace('/', "\\")],
            |row| row.get(0),
        )?;
        let tests: Vec<String> = rows.collect::<std::result::Result<_, _>>()?;
        Ok(tests)
    }

    fn get_baseline_fingerprint_internal(&self, filename: &str) -> Result<Option<Fingerprint>> {
        let conn = self.read_conn()?;

        conn.query_row(
            "SELECT filename, method_checksums, mtime, fsha
             FROM baseline_fp
             WHERE filename = ?1",
            params![filename],
            |row| {
                let checksums_blob: Vec<u8> = row.get(1)?;
                let checksums = deserialize_checksums(&checksums_blob);

                Ok(Fingerprint {
                    filename: row.get(0)?,
                    checksums,
                    mtime: row.get(2)?,
                    file_hash: row.get(3)?,
                    blocks: None,
                })
            },
        )
        .optional()
        .context("Failed to query baseline fingerprint")
    }

    /// Get all baseline fingerprints in a single query
    ///
    /// Returns a HashMap of filename -> Fingerprint for efficient lookup
    pub fn get_all_baseline_fingerprints(&self) -> Result<HashMap<String, Fingerprint>> {
        let conn = self.read_conn()?;

        let mut stmt =
            conn.prepare("SELECT filename, method_checksums, mtime, fsha FROM baseline_fp")?;

        let fingerprints = stmt
            .query_map([], |row| {
                let filename: String = row.get(0)?;
                let checksums = deserialize_checksums(row.get_ref(1)?.as_blob()?);
                Ok((
                    filename.clone(),
                    Fingerprint {
                        filename,
                        checksums,
                        mtime: row.get(2)?,
                        file_hash: row.get(3)?,
                        blocks: None,
                    },
                ))
            })?
            .collect::<Result<_, _>>()?;

        Ok(fingerprints)
    }
}

/// Serialize checksums (Vec<i32>) to blob
fn serialize_checksums(checksums: &[i32]) -> Vec<u8> {
    checksums.iter().flat_map(|c| c.to_le_bytes()).collect()
}

/// Deserialize checksums from blob to Vec<i32>
fn deserialize_checksums(blob: &[u8]) -> Vec<i32> {
    let (chunks, _) = blob.as_chunks::<4>();
    chunks.iter().copied().map(i32::from_le_bytes).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::NamedTempFile;

    #[test]
    fn test_database_creation() {
        let temp_db = NamedTempFile::new().unwrap();
        let db = PytestDiffDatabase::new_internal(temp_db.path().to_str().unwrap());
        assert!(db.is_ok());
    }

    #[test]
    fn test_save_and_retrieve_fingerprint() {
        let temp_db = NamedTempFile::new().unwrap();
        let db = PytestDiffDatabase::new_internal(temp_db.path().to_str().unwrap()).unwrap();

        let fp = Fingerprint {
            filename: "test.py".to_string(),
            checksums: vec![123, 456, 789],
            file_hash: "abc123".to_string(),
            mtime: 1.0,
            blocks: None,
        };

        let fp_id = db.get_or_create_fingerprint(&fp).unwrap();
        assert!(fp_id > 0);

        // Retrieving again should return same ID
        let fp_id2 = db.get_or_create_fingerprint(&fp).unwrap();
        assert_eq!(fp_id, fp_id2);
    }

    #[test]
    fn test_save_test_execution() {
        let temp_db = NamedTempFile::new().unwrap();
        let mut db = PytestDiffDatabase::new_internal(temp_db.path().to_str().unwrap()).unwrap();

        let fp = Fingerprint {
            filename: "test.py".to_string(),
            checksums: vec![123],
            file_hash: "abc".to_string(),
            mtime: 1.0,
            blocks: None,
        };

        db.save_test_execution_internal("test_example", vec![fp], 0.5, false, "3.12")
            .unwrap();

        let stats = db.get_stats_internal().unwrap();
        assert_eq!(stats["test_count"], 1);
        assert_eq!(stats["file_count"], 1);
    }

    #[test]
    fn test_checksum_serialization() {
        let checksums = vec![123, -456, 789, -1];
        let blob = serialize_checksums(&checksums);
        let deserialized = deserialize_checksums(&blob);

        assert_eq!(checksums, deserialized);
    }

    #[test]
    fn test_import_baseline_from() {
        // Create source database with baseline fingerprints
        let source_db_file = NamedTempFile::new().unwrap();
        let mut source_db =
            PytestDiffDatabase::new_internal(source_db_file.path().to_str().unwrap()).unwrap();

        let fp1 = Fingerprint {
            filename: "src/foo.py".to_string(),
            checksums: vec![10, 20, 30],
            file_hash: "hash_foo".to_string(),
            mtime: 1.0,
            blocks: None,
        };
        let fp2 = Fingerprint {
            filename: "src/bar.py".to_string(),
            checksums: vec![40, 50],
            file_hash: "hash_bar".to_string(),
            mtime: 2.0,
            blocks: None,
        };

        source_db.save_baseline_fingerprint_internal(fp1).unwrap();
        source_db.save_baseline_fingerprint_internal(fp2).unwrap();
        source_db.close_and_checkpoint().unwrap();

        // Create target database (empty)
        let target_db_file = NamedTempFile::new().unwrap();
        let mut target_db =
            PytestDiffDatabase::new_internal(target_db_file.path().to_str().unwrap()).unwrap();

        // Verify target has no baselines
        let stats = target_db.get_stats_internal().unwrap();
        assert_eq!(stats["baseline_count"], 0);

        // Import from source
        let result = target_db
            .import_baseline_from_internal(source_db_file.path().to_str().unwrap())
            .unwrap();
        assert_eq!(result.baseline_count, 2);
        assert_eq!(result.test_execution_count, 0);

        // Verify baselines were imported
        let stats = target_db.get_stats_internal().unwrap();
        assert_eq!(stats["baseline_count"], 2);

        let imported_fp = target_db
            .get_baseline_fingerprint_internal("src/foo.py")
            .unwrap()
            .unwrap();
        assert_eq!(imported_fp.checksums, vec![10, 20, 30]);
        assert_eq!(imported_fp.file_hash, "hash_foo");
    }

    #[test]
    fn test_import_baseline_from_nonexistent() {
        let temp_db = NamedTempFile::new().unwrap();
        let mut db = PytestDiffDatabase::new_internal(temp_db.path().to_str().unwrap()).unwrap();

        let result = db.import_baseline_from_internal("/nonexistent/path.db");
        assert!(result.is_err());
    }

    #[test]
    fn test_metadata_set_and_get() {
        let temp_db = NamedTempFile::new().unwrap();
        let db = PytestDiffDatabase::new_internal(temp_db.path().to_str().unwrap()).unwrap();

        // Initially missing
        assert_eq!(db.get_metadata_internal("baseline_commit").unwrap(), None);

        // Set and retrieve
        db.set_metadata_internal("baseline_commit", "abc123def")
            .unwrap();
        assert_eq!(
            db.get_metadata_internal("baseline_commit").unwrap(),
            Some("abc123def".to_string())
        );

        // Overwrite
        db.set_metadata_internal("baseline_commit", "new_sha")
            .unwrap();
        assert_eq!(
            db.get_metadata_internal("baseline_commit").unwrap(),
            Some("new_sha".to_string())
        );
    }

    #[test]
    fn test_import_baseline_copies_metadata() {
        // Create source database with baseline + metadata
        let source_db_file = NamedTempFile::new().unwrap();
        let mut source_db =
            PytestDiffDatabase::new_internal(source_db_file.path().to_str().unwrap()).unwrap();

        let fp = Fingerprint {
            filename: "src/foo.py".to_string(),
            checksums: vec![10, 20],
            file_hash: "hash_foo".to_string(),
            mtime: 1.0,
            blocks: None,
        };
        source_db.save_baseline_fingerprint_internal(fp).unwrap();
        source_db
            .set_metadata_internal("baseline_commit", "source_sha_123")
            .unwrap();
        source_db.close_and_checkpoint().unwrap();

        // Create target database
        let target_db_file = NamedTempFile::new().unwrap();
        let mut target_db =
            PytestDiffDatabase::new_internal(target_db_file.path().to_str().unwrap()).unwrap();

        // Verify no metadata initially
        assert_eq!(
            target_db.get_metadata_internal("baseline_commit").unwrap(),
            None
        );

        // Import from source
        target_db
            .import_baseline_from_internal(source_db_file.path().to_str().unwrap())
            .unwrap();

        // Verify metadata was copied
        assert_eq!(
            target_db.get_metadata_internal("baseline_commit").unwrap(),
            Some("source_sha_123".to_string())
        );
    }

    #[test]
    fn test_merge_baseline_from() {
        // Create first source database with some baselines
        let source1_file = NamedTempFile::new().unwrap();
        let mut source1_db =
            PytestDiffDatabase::new_internal(source1_file.path().to_str().unwrap()).unwrap();

        let fp1 = Fingerprint {
            filename: "src/foo.py".to_string(),
            checksums: vec![10, 20, 30],
            file_hash: "hash_foo".to_string(),
            mtime: 1.0,
            blocks: None,
        };
        source1_db.save_baseline_fingerprint_internal(fp1).unwrap();
        source1_db.close_and_checkpoint().unwrap();

        // Create second source database with different baselines
        let source2_file = NamedTempFile::new().unwrap();
        let mut source2_db =
            PytestDiffDatabase::new_internal(source2_file.path().to_str().unwrap()).unwrap();

        let fp2 = Fingerprint {
            filename: "src/bar.py".to_string(),
            checksums: vec![40, 50],
            file_hash: "hash_bar".to_string(),
            mtime: 2.0,
            blocks: None,
        };
        source2_db.save_baseline_fingerprint_internal(fp2).unwrap();
        source2_db.close_and_checkpoint().unwrap();

        // Create target database and merge both sources
        let target_db_file = NamedTempFile::new().unwrap();
        let mut target_db =
            PytestDiffDatabase::new_internal(target_db_file.path().to_str().unwrap()).unwrap();

        // Verify target has no baselines
        let stats = target_db.get_stats_internal().unwrap();
        assert_eq!(stats["baseline_count"], 0);

        // Merge first source
        let result1 = target_db
            .merge_baseline_from_internal(source1_file.path().to_str().unwrap())
            .unwrap();
        assert_eq!(result1.baseline_count, 1);
        assert_eq!(result1.test_execution_count, 0);

        // Verify first merge
        let stats = target_db.get_stats_internal().unwrap();
        assert_eq!(stats["baseline_count"], 1);

        // Merge second source (should accumulate, not replace)
        let result2 = target_db
            .merge_baseline_from_internal(source2_file.path().to_str().unwrap())
            .unwrap();
        assert_eq!(result2.baseline_count, 1);
        assert_eq!(result2.test_execution_count, 0);

        // Verify both baselines exist
        let stats = target_db.get_stats_internal().unwrap();
        assert_eq!(stats["baseline_count"], 2);

        // Verify both fingerprints are accessible
        let imported_fp1 = target_db
            .get_baseline_fingerprint_internal("src/foo.py")
            .unwrap()
            .unwrap();
        assert_eq!(imported_fp1.checksums, vec![10, 20, 30]);

        let imported_fp2 = target_db
            .get_baseline_fingerprint_internal("src/bar.py")
            .unwrap()
            .unwrap();
        assert_eq!(imported_fp2.checksums, vec![40, 50]);
    }

    #[test]
    fn test_merge_baseline_from_replaces_same_file() {
        // Test that merging a database with the same file replaces it
        let source1_file = NamedTempFile::new().unwrap();
        let mut source1_db =
            PytestDiffDatabase::new_internal(source1_file.path().to_str().unwrap()).unwrap();

        let fp1 = Fingerprint {
            filename: "src/foo.py".to_string(),
            checksums: vec![10, 20],
            file_hash: "hash_old".to_string(),
            mtime: 1.0,
            blocks: None,
        };
        source1_db.save_baseline_fingerprint_internal(fp1).unwrap();
        source1_db.close_and_checkpoint().unwrap();

        // Create second source with same filename but different content
        let source2_file = NamedTempFile::new().unwrap();
        let mut source2_db =
            PytestDiffDatabase::new_internal(source2_file.path().to_str().unwrap()).unwrap();

        let fp2 = Fingerprint {
            filename: "src/foo.py".to_string(),
            checksums: vec![30, 40, 50],
            file_hash: "hash_new".to_string(),
            mtime: 2.0,
            blocks: None,
        };
        source2_db.save_baseline_fingerprint_internal(fp2).unwrap();
        source2_db.close_and_checkpoint().unwrap();

        // Merge both into target
        let target_db_file = NamedTempFile::new().unwrap();
        let mut target_db =
            PytestDiffDatabase::new_internal(target_db_file.path().to_str().unwrap()).unwrap();

        target_db
            .merge_baseline_from_internal(source1_file.path().to_str().unwrap())
            .unwrap();
        target_db
            .merge_baseline_from_internal(source2_file.path().to_str().unwrap())
            .unwrap();

        // Should still have 1 baseline (replaced)
        let stats = target_db.get_stats_internal().unwrap();
        assert_eq!(stats["baseline_count"], 1);

        // The newer version should win
        let imported_fp = target_db
            .get_baseline_fingerprint_internal("src/foo.py")
            .unwrap()
            .unwrap();
        assert_eq!(imported_fp.checksums, vec![30, 40, 50]);
        assert_eq!(imported_fp.file_hash, "hash_new");
    }

    #[test]
    fn test_get_affected_tests() {
        let temp_db = NamedTempFile::new().unwrap();
        let mut db = PytestDiffDatabase::new_internal(temp_db.path().to_str().unwrap()).unwrap();

        let fp = Fingerprint {
            filename: "module.py".to_string(),
            checksums: vec![100, 200],
            file_hash: "hash1".to_string(),
            mtime: 1.0,
            blocks: None,
        };

        db.save_test_execution_internal("test_one", vec![fp.clone()], 0.1, false, "3.12")
            .unwrap();
        db.save_test_execution_internal("test_two", vec![fp], 0.2, false, "3.12")
            .unwrap();

        let mut changed = HashMap::new();
        changed.insert("module.py".to_string(), vec![100]);

        let affected = db.get_affected_tests_internal(changed).unwrap();
        assert_eq!(affected.len(), 2);
        assert!(affected.contains(&"test_one".to_string()));
        assert!(affected.contains(&"test_two".to_string()));
    }

    #[test]
    fn test_import_baseline_copies_test_executions() {
        // Create source database with test execution data
        let source_db_file = NamedTempFile::new().unwrap();
        let mut source_db =
            PytestDiffDatabase::new_internal(source_db_file.path().to_str().unwrap()).unwrap();

        let fp = Fingerprint {
            filename: "module.py".to_string(),
            checksums: vec![100, 200],
            file_hash: "hash1".to_string(),
            mtime: 1.0,
            blocks: None,
        };

        source_db
            .save_test_execution_internal("test_one", vec![fp.clone()], 0.1, false, "3.12")
            .unwrap();
        source_db
            .save_test_execution_internal("test_two", vec![fp], 0.2, false, "3.12")
            .unwrap();
        source_db
            .save_baseline_fingerprint_internal(Fingerprint {
                filename: "module.py".to_string(),
                checksums: vec![100, 200],
                file_hash: "hash1".to_string(),
                mtime: 1.0,
                blocks: None,
            })
            .unwrap();
        source_db.close_and_checkpoint().unwrap();

        // Import into target
        let target_db_file = NamedTempFile::new().unwrap();
        let mut target_db =
            PytestDiffDatabase::new_internal(target_db_file.path().to_str().unwrap()).unwrap();

        let result = target_db
            .import_baseline_from_internal(source_db_file.path().to_str().unwrap())
            .unwrap();
        assert_eq!(result.baseline_count, 1);
        assert_eq!(result.test_execution_count, 2);

        // Verify get_affected_tests works on the imported data
        let mut changed = HashMap::new();
        changed.insert("module.py".to_string(), vec![100]);

        let affected = target_db.get_affected_tests_internal(changed).unwrap();
        assert_eq!(affected.len(), 2);
        assert!(affected.contains(&"test_one".to_string()));
        assert!(affected.contains(&"test_two".to_string()));
    }

    #[test]
    fn test_merge_copies_test_executions_with_remap() {
        // Create first source with test execution data
        let source1_file = NamedTempFile::new().unwrap();
        let mut source1_db =
            PytestDiffDatabase::new_internal(source1_file.path().to_str().unwrap()).unwrap();

        let fp1 = Fingerprint {
            filename: "module_a.py".to_string(),
            checksums: vec![100],
            file_hash: "hash_a".to_string(),
            mtime: 1.0,
            blocks: None,
        };
        source1_db
            .save_test_execution_internal("test_alpha", vec![fp1], 0.1, false, "3.12")
            .unwrap();
        source1_db.close_and_checkpoint().unwrap();

        // Create second source with different test execution data
        let source2_file = NamedTempFile::new().unwrap();
        let mut source2_db =
            PytestDiffDatabase::new_internal(source2_file.path().to_str().unwrap()).unwrap();

        let fp2 = Fingerprint {
            filename: "module_b.py".to_string(),
            checksums: vec![200],
            file_hash: "hash_b".to_string(),
            mtime: 2.0,
            blocks: None,
        };
        source2_db
            .save_test_execution_internal("test_beta", vec![fp2], 0.2, false, "3.12")
            .unwrap();
        source2_db.close_and_checkpoint().unwrap();

        // Merge both into target
        let target_db_file = NamedTempFile::new().unwrap();
        let mut target_db =
            PytestDiffDatabase::new_internal(target_db_file.path().to_str().unwrap()).unwrap();

        let result1 = target_db
            .merge_baseline_from_internal(source1_file.path().to_str().unwrap())
            .unwrap();
        assert_eq!(result1.test_execution_count, 1);

        let result2 = target_db
            .merge_baseline_from_internal(source2_file.path().to_str().unwrap())
            .unwrap();
        assert_eq!(result2.test_execution_count, 1);

        // Verify both tests are found via get_affected_tests
        let mut changed_a = HashMap::new();
        changed_a.insert("module_a.py".to_string(), vec![100]);
        let affected_a = target_db.get_affected_tests_internal(changed_a).unwrap();
        assert_eq!(affected_a, vec!["test_alpha"]);

        let mut changed_b = HashMap::new();
        changed_b.insert("module_b.py".to_string(), vec![200]);
        let affected_b = target_db.get_affected_tests_internal(changed_b).unwrap();
        assert_eq!(affected_b, vec!["test_beta"]);
    }

    #[test]
    fn test_import_from_old_db_without_test_data() {
        // Create a source database that only has baseline_fp (simulates old DB format)
        // Since all DBs created by new_internal have the full schema, we simulate
        // an "old" DB by just not inserting any test data
        let source_db_file = NamedTempFile::new().unwrap();
        let mut source_db =
            PytestDiffDatabase::new_internal(source_db_file.path().to_str().unwrap()).unwrap();

        source_db
            .save_baseline_fingerprint_internal(Fingerprint {
                filename: "module.py".to_string(),
                checksums: vec![42],
                file_hash: "hash42".to_string(),
                mtime: 1.0,
                blocks: None,
            })
            .unwrap();
        source_db.close_and_checkpoint().unwrap();

        // Import into target
        let target_db_file = NamedTempFile::new().unwrap();
        let mut target_db =
            PytestDiffDatabase::new_internal(target_db_file.path().to_str().unwrap()).unwrap();

        let result = target_db
            .import_baseline_from_internal(source_db_file.path().to_str().unwrap())
            .unwrap();
        assert_eq!(result.baseline_count, 1);
        assert_eq!(result.test_execution_count, 0);

        // Verify baseline was imported
        let stats = target_db.get_stats_internal().unwrap();
        assert_eq!(stats["baseline_count"], 1);
    }

    #[test]
    fn test_merge_from_old_db_without_test_data() {
        // Same as above but for merge path
        let source_db_file = NamedTempFile::new().unwrap();
        let mut source_db =
            PytestDiffDatabase::new_internal(source_db_file.path().to_str().unwrap()).unwrap();

        source_db
            .save_baseline_fingerprint_internal(Fingerprint {
                filename: "module.py".to_string(),
                checksums: vec![42],
                file_hash: "hash42".to_string(),
                mtime: 1.0,
                blocks: None,
            })
            .unwrap();
        source_db.close_and_checkpoint().unwrap();

        // Merge into target
        let target_db_file = NamedTempFile::new().unwrap();
        let mut target_db =
            PytestDiffDatabase::new_internal(target_db_file.path().to_str().unwrap()).unwrap();

        let result = target_db
            .merge_baseline_from_internal(source_db_file.path().to_str().unwrap())
            .unwrap();
        assert_eq!(result.baseline_count, 1);
        assert_eq!(result.test_execution_count, 0);

        // Verify baseline was merged
        let stats = target_db.get_stats_internal().unwrap();
        assert_eq!(stats["baseline_count"], 1);
    }

    #[test]
    fn test_merge_unions_baseline_scope_and_collected_nodeids() {
        // Source 1: scope = ["tests/integration/oh"]
        let source1_file = NamedTempFile::new().unwrap();
        let mut source1_db =
            PytestDiffDatabase::new_internal(source1_file.path().to_str().unwrap()).unwrap();
        source1_db
            .set_metadata_internal("baseline_scope", r#"["tests/integration/oh"]"#)
            .unwrap();
        source1_db
            .set_metadata_internal("baseline_collected_nodeids", r#"["a.py::test_a"]"#)
            .unwrap();
        source1_db
            .save_baseline_fingerprint_internal(Fingerprint {
                filename: "a.py".to_string(),
                checksums: vec![1],
                file_hash: "h1".to_string(),
                mtime: 1.0,
                blocks: None,
            })
            .unwrap();
        source1_db.close_and_checkpoint().unwrap();

        // Source 2: scope = ["tests/integration/oh_worker", "tests/integration/factories"]
        let source2_file = NamedTempFile::new().unwrap();
        let mut source2_db =
            PytestDiffDatabase::new_internal(source2_file.path().to_str().unwrap()).unwrap();
        source2_db
            .set_metadata_internal(
                "baseline_scope",
                r#"["tests/integration/oh_worker","tests/integration/factories"]"#,
            )
            .unwrap();
        source2_db
            .set_metadata_internal("baseline_collected_nodeids", r#"["b.py::test_b"]"#)
            .unwrap();
        source2_db
            .save_baseline_fingerprint_internal(Fingerprint {
                filename: "b.py".to_string(),
                checksums: vec![2],
                file_hash: "h2".to_string(),
                mtime: 2.0,
                blocks: None,
            })
            .unwrap();
        source2_db.close_and_checkpoint().unwrap();

        // Merge both into target
        let target_file = NamedTempFile::new().unwrap();
        let mut target_db =
            PytestDiffDatabase::new_internal(target_file.path().to_str().unwrap()).unwrap();

        target_db
            .merge_baseline_from_internal(source1_file.path().to_str().unwrap())
            .unwrap();
        target_db
            .merge_baseline_from_internal(source2_file.path().to_str().unwrap())
            .unwrap();

        let collected = target_db
            .get_metadata_internal("baseline_collected_nodeids")
            .unwrap()
            .unwrap();
        assert_eq!(collected, r#"["a.py::test_a","b.py::test_b"]"#);

        // baseline_scope should be the union of both, sorted
        let scope = target_db
            .get_metadata_internal("baseline_scope")
            .unwrap()
            .unwrap();
        let parsed: Vec<String> = serde_json::from_str(&scope).unwrap();
        assert_eq!(
            parsed,
            vec![
                "tests/integration/factories",
                "tests/integration/oh",
                "tests/integration/oh_worker",
            ]
        );
    }

    #[test]
    fn test_merge_baseline_scope_with_duplicates() {
        // Two sources with overlapping scopes
        let source1_file = NamedTempFile::new().unwrap();
        let mut source1_db =
            PytestDiffDatabase::new_internal(source1_file.path().to_str().unwrap()).unwrap();
        source1_db
            .set_metadata_internal("baseline_scope", r#"["tests/a","tests/b"]"#)
            .unwrap();
        source1_db
            .save_baseline_fingerprint_internal(Fingerprint {
                filename: "a.py".to_string(),
                checksums: vec![1],
                file_hash: "h1".to_string(),
                mtime: 1.0,
                blocks: None,
            })
            .unwrap();
        source1_db.close_and_checkpoint().unwrap();

        let source2_file = NamedTempFile::new().unwrap();
        let mut source2_db =
            PytestDiffDatabase::new_internal(source2_file.path().to_str().unwrap()).unwrap();
        source2_db
            .set_metadata_internal("baseline_scope", r#"["tests/b","tests/c"]"#)
            .unwrap();
        source2_db
            .save_baseline_fingerprint_internal(Fingerprint {
                filename: "b.py".to_string(),
                checksums: vec![2],
                file_hash: "h2".to_string(),
                mtime: 2.0,
                blocks: None,
            })
            .unwrap();
        source2_db.close_and_checkpoint().unwrap();

        let target_file = NamedTempFile::new().unwrap();
        let mut target_db =
            PytestDiffDatabase::new_internal(target_file.path().to_str().unwrap()).unwrap();

        target_db
            .merge_baseline_from_internal(source1_file.path().to_str().unwrap())
            .unwrap();
        target_db
            .merge_baseline_from_internal(source2_file.path().to_str().unwrap())
            .unwrap();

        let scope = target_db
            .get_metadata_internal("baseline_scope")
            .unwrap()
            .unwrap();
        let parsed: Vec<String> = serde_json::from_str(&scope).unwrap();
        // Duplicates removed, sorted
        assert_eq!(parsed, vec!["tests/a", "tests/b", "tests/c"]);
    }
}
