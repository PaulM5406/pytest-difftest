// Fingerprinting and change detection
//
// This module handles:
// - Calculating file fingerprints (file hash + block checksums)
// - Detecting which files have changed
// - Identifying which specific blocks changed
// - Processing coverage data with concurrent block filtering

use anyhow::{Context, Result};
use pyo3::prelude::*;
use rayon::prelude::*;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::UNIX_EPOCH;
use walkdir::WalkDir;

use crate::database::{PytestDiffDatabase, SelectionSnapshot};
use crate::parser::parse_module_internal;
use crate::types::{Block, ChangedFiles, Fingerprint};

// Large pools spend more CPU contending for small reads. Keep work stealing
// for uneven source sizes and leave the global pool available for AST parsing.
fn read_sources<T: Send>(read: impl FnOnce() -> T + Send) -> T {
    const MAX_READERS: usize = 16;
    static POOL: LazyLock<Option<rayon::ThreadPool>> = LazyLock::new(|| {
        if std::env::var_os("RAYON_NUM_THREADS").is_some()
            || std::thread::available_parallelism().ok()?.get() <= MAX_READERS
        {
            return None;
        }
        rayon::ThreadPoolBuilder::new()
            .num_threads(MAX_READERS)
            .build()
            .ok()
    });

    if rayon::current_thread_index().is_none() {
        if let Some(pool) = &*POOL {
            return pool.install(read);
        }
    }
    read()
}

/// Compare Windows volumes independently of the verbatim marker added by
/// canonicalize. Keep the original paths for filesystem access.
fn relative_path<'a>(path: &'a Path, root: &Path) -> Option<&'a Path> {
    #[cfg(windows)]
    {
        use std::path::{Component, Prefix};

        fn volume(prefix: Prefix<'_>) -> Prefix<'_> {
            match prefix {
                Prefix::VerbatimDisk(drive) | Prefix::Disk(drive) => {
                    Prefix::Disk(drive.to_ascii_uppercase())
                }
                Prefix::VerbatimUNC(server, share) => Prefix::UNC(server, share),
                other => other,
            }
        }

        let mut file = path.components();
        let mut base = root.components();
        if let (Some(Component::Prefix(a)), Some(Component::Prefix(b))) = (file.next(), base.next())
        {
            if volume(a.kind()) != volume(b.kind()) {
                return None;
            }
            return file.as_path().strip_prefix(base.as_path()).ok();
        }
    }
    path.strip_prefix(root).ok()
}

/// Use pytest's slash-separated names in snapshots, coverage and selection.
fn relative_key<'a>(path: &'a Path, root: &Path) -> Option<Cow<'a, str>> {
    let name = relative_path(path, root)?.to_str()?;
    #[cfg(windows)]
    if name.contains('\\') {
        return Some(Cow::Owned(name.replace('\\', "/")));
    }
    Some(Cow::Borrowed(name))
}

fn make_relative(abs_path: &str, project_root: &str) -> String {
    relative_key(Path::new(abs_path), Path::new(project_root))
        .unwrap_or(Cow::Borrowed(abs_path))
        .into_owned()
}

/// Calculate fingerprint for a single Python file
///
/// # Arguments
/// * `path` - Path to the Python file
///
/// # Returns
/// * Fingerprint containing blocks, checksums, hash, and mtime
#[pyfunction]
#[pyo3(signature = (path, project_root=None))]
pub fn calculate_fingerprint(path: &str, project_root: Option<&str>) -> PyResult<Fingerprint> {
    let mut fingerprint = calculate_fingerprint_internal(path).map_err(|e| {
        pyo3::exceptions::PyIOError::new_err(format!("Failed to calculate fingerprint: {}", e))
    })?;

    if let Some(root) = project_root {
        fingerprint.filename = make_relative(&fingerprint.filename, root);
    }

    Ok(fingerprint)
}

pub(crate) fn calculate_fingerprint_internal(path: &str) -> Result<Fingerprint> {
    let path = Path::new(path);

    // Read file content
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("Failed to read file: {}", path.display()))?;

    // Calculate file-level hash using Blake3 (fast!)
    let file_hash = blake3::hash(content.as_bytes()).to_hex().to_string();

    // RustPython may lag the project's Python syntax. Save the file hash anyway.
    // Even an empty Python module normally has at least one block.
    let blocks = parse_module_internal(&content).unwrap_or_default();

    // Extract checksums
    let checksums: Vec<i32> = blocks.iter().map(|b| b.checksum).collect();

    // Get modification time
    let metadata = std::fs::metadata(path)
        .with_context(|| format!("Failed to get metadata for: {}", path.display()))?;
    let mtime = metadata
        .modified()
        .with_context(|| "Failed to get modification time")?
        .duration_since(UNIX_EPOCH)
        .with_context(|| "Invalid modification time")?
        .as_secs_f64();

    Ok(Fingerprint {
        filename: path.to_string_lossy().to_string(),
        checksums,
        file_hash,
        mtime,
        blocks: Some(blocks),
    })
}

/// Save baseline fingerprints for all Python files in a project
///
/// This establishes the "known good" state that change detection compares against.
/// Should be called after tests pass to set the baseline.
///
/// # Arguments
/// * `db_path` - Path to the pytest-difftest database
/// * `project_root` - Root directory of the project
/// * `verbose` - Whether to print debug information
/// * `scope_paths` - Pytest collection scope, retained for API compatibility
/// * `force` - Force recomputation of all fingerprints, even for unchanged files
///
/// # Returns
/// * Number of files added to baseline
#[pyfunction]
#[pyo3(signature = (db_path, project_root, verbose, scope_paths, force=false))]
pub fn save_baseline(
    db_path: &str,
    project_root: &str,
    verbose: bool,
    scope_paths: Vec<String>,
    force: bool,
) -> PyResult<usize> {
    let count = save_baseline_internal(db_path, project_root, verbose, scope_paths, force)
        .map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("Failed to save baseline: {}", e))
        })?;

    Ok(count)
}

fn save_baseline_internal(
    db_path: &str,
    project_root: &str,
    verbose: bool,
    _scope_paths: Vec<String>,
    force: bool,
) -> Result<usize> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    let start = Instant::now();
    let mut db = PytestDiffDatabase::open(db_path)?;
    if verbose {
        eprintln!(
            "[rust] Database opened in {:.3}s",
            start.elapsed().as_secs_f64()
        );
    }

    let find_start = Instant::now();
    let scan = scan_python_files(project_root, false)?;
    let project_root = scan.root.to_str().context("Non-UTF-8 project root")?;
    let python_files = scan.files;
    if verbose {
        eprintln!(
            "pytest-difftest: Scanning {} Python files... ({:.3}s)",
            python_files.len(),
            find_start.elapsed().as_secs_f64()
        );
    }

    // Load ALL existing baselines in a single query (much faster than N queries)
    let baseline_start = Instant::now();
    let existing_baselines = db.get_all_baseline_fingerprints()?;

    if verbose {
        eprintln!(
            "[rust] Loaded {} existing baselines in {:.3}s (single query)",
            existing_baselines.len(),
            baseline_start.elapsed().as_secs_f64()
        );
    }

    let processing_start = Instant::now();
    let total_files = python_files.len();

    // Progress counters for parallel processing
    let progress_counter = Arc::new(AtomicUsize::new(0));
    let skipped_unchanged = Arc::new(AtomicUsize::new(0));

    if verbose {
        let mode = if force { "force" } else { "incremental" };
        eprintln!("[rust] Calculating fingerprints in parallel ({})...", mode);
    }

    // PARALLEL: Calculate fingerprints, skipping unchanged files (unless force=true)
    let fp_calc_start = Instant::now();
    let fingerprints: Vec<(String, Option<Fingerprint>)> = python_files
        .par_iter()
        .map(|path| {
            let path_str = path.to_string_lossy().to_string();
            let rel_path = make_relative(&path_str, project_root);

            // Update progress counter
            let count = progress_counter.fetch_add(1, Ordering::Relaxed) + 1;
            // Print progress every 50 files in verbose mode
            if verbose && (count.is_multiple_of(50) || count == total_files) {
                eprintln!(
                    "pytest-difftest: Fingerprinting files... {}/{} ({:.0}%)",
                    count,
                    total_files,
                    count as f64 / total_files as f64 * 100.0
                );
            }

            // Check if we can skip this file (hash unchanged) - only when not forcing
            // Lookup by relative path since baselines are stored with relative paths
            if !force {
                if let Some(existing) = existing_baselines.get(&rel_path) {
                    // Compute Blake3 hash (cheap: ~1ms for typical file)
                    if let Ok(content) = std::fs::read_to_string(path) {
                        let current_hash = blake3::hash(content.as_bytes()).to_hex().to_string();

                        if current_hash == existing.file_hash {
                            // Hash matches - file content unchanged, skip expensive AST parsing
                            skipped_unchanged.fetch_add(1, Ordering::Relaxed);
                            return (rel_path, None); // None means "keep existing"
                        }
                    }
                }
            }

            // File is new or changed (or force=true) - compute full fingerprint
            let fp_start = Instant::now();
            let result = calculate_fingerprint_internal(&path_str);

            // Log slow files
            if verbose && fp_start.elapsed().as_millis() > 100 {
                eprintln!(
                    "[rust]   Fingerprint for {} took {:.3}s",
                    path.file_name().unwrap_or_default().to_string_lossy(),
                    fp_start.elapsed().as_secs_f64()
                );
            }

            match result {
                Ok(mut fp) => {
                    // Store relative path in the fingerprint
                    fp.filename = rel_path.clone();
                    (rel_path, Some(fp))
                }
                Err(e) => {
                    if verbose {
                        eprintln!("[rust]   Skipping {}: {}", rel_path, e);
                    }
                    (rel_path, None)
                }
            }
        })
        .collect();

    let unchanged_count = skipped_unchanged.load(Ordering::Relaxed);
    let changed_file_count = total_files - unchanged_count;
    if verbose {
        eprintln!(
            "pytest-difftest: Fingerprinted {} files ({} changed, {} unchanged) in {:.1}s",
            total_files,
            changed_file_count,
            unchanged_count,
            fp_calc_start.elapsed().as_secs_f64()
        );
    }

    // SEQUENTIAL: Save only changed fingerprints to database
    let db_save_start = Instant::now();
    let mut fingerprints_to_save = Vec::new();

    for (_path_str, maybe_fp) in fingerprints {
        if let Some(fp) = maybe_fp {
            fingerprints_to_save.push(fp);
        }
        // If None and we have existing baseline, it's already in DB (unchanged)
        // If None and no existing baseline, it was an error (already logged)
    }

    let changed_count = fingerprints_to_save.len();
    let deleted = deleted_files(project_root, existing_baselines, &python_files);
    let count = if changed_count > 0 || !deleted.is_empty() {
        if verbose {
            eprint!(
                "pytest-difftest: Writing {} fingerprints to database...",
                changed_count
            );
        }
        let c = db.save_baseline_fingerprints_batch(fingerprints_to_save, &deleted)?;
        if verbose {
            eprintln!(" done ({:.1}s)", db_save_start.elapsed().as_secs_f64());
        }
        c
    } else {
        0
    };

    if verbose {
        eprintln!(
            "[rust] Saved {} changed fingerprints to DB in {:.3}s",
            count,
            db_save_start.elapsed().as_secs_f64()
        );
        eprintln!(
            "[rust] Total processing time: {:.3}s",
            processing_start.elapsed().as_secs_f64()
        );
        eprintln!(
            "[rust] Summary: {} total, {} unchanged (skipped), {} updated",
            total_files, unchanged_count, count
        );
    }

    // Checkpoint WAL to remove -wal and -shm files
    db.close_and_checkpoint()?;

    // Return total baseline count (unchanged + updated)
    Ok(unchanged_count + count)
}

/// Detect changes between current filesystem state and database
///
/// Compares content hashes before parsing changed files for block-level checksums.
///
/// # Arguments
/// * `db_path` - Path to the pytest-difftest database
/// * `project_root` - Root directory of the project
/// * `scope_paths` - Pytest collection scope, retained for API compatibility
///
/// # Returns
/// * ChangedFiles containing list of modified files and changed blocks
#[pyfunction]
pub fn detect_changes(
    db_path: &str,
    project_root: &str,
    scope_paths: Vec<String>,
) -> PyResult<ChangedFiles> {
    let changes = read_sources(|| detect_changes_internal(db_path, project_root, scope_paths))
        .map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("Failed to detect changes: {}", e))
        })?;

    Ok(changes)
}

fn deleted_files(
    project_root: &str,
    mut baselines: HashMap<String, Fingerprint>,
    scanned: &[PathBuf],
) -> Vec<String> {
    let root = Path::new(project_root);
    for path in scanned {
        if let Some(relative) = relative_key(path, root) {
            baselines.remove(relative.as_ref());
        }
    }

    // A directory can replace a Python file. An exclusion or symlink can also
    // hide an entire package even though every old path still exists.
    baselines.into_keys().collect()
}

fn is_test_module(path: &Path) -> bool {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    name.starts_with("test_") || name.ends_with("_test.py")
}

fn is_test_support(path: &Path) -> bool {
    path.ends_with("conftest.py")
        || (!is_test_module(path) && path.iter().any(|part| part == "tests" || part == "test"))
}

fn detect_changes_internal(
    db_path: &str,
    project_root: &str,
    _scope_paths: Vec<String>,
) -> Result<ChangedFiles> {
    // Load the snapshot while walking the checkout. Keep the SQLite
    // connection on one thread and share only its result.
    let (scan, baselines) = rayon::join(
        || scan_python_files(project_root, false),
        || PytestDiffDatabase::open(db_path)?.get_all_baseline_fingerprints(),
    );
    let SourceScan {
        root,
        files: python_files,
        directory_link,
    } = scan?;
    let project_root = root.to_str().context("Non-UTF-8 project root")?;
    let baselines = baselines?;

    // Process files in PARALLEL using rayon
    // Now that we have all baselines in memory, we don't need DB access per file
    let changed_entries: Vec<_> = python_files
        .par_iter()
        .filter_map(|path| {
            let rel_path = relative_key(path, &root).unwrap_or_else(|| path.to_string_lossy());
            match check_file_changed_with_baseline(&baselines, path, &rel_path) {
                Ok(Some(change)) => Some((rel_path.into_owned(), change)),
                Ok(None) => None,
                Err(_) => Some((
                    rel_path.into_owned(),
                    FileChange {
                        checksums: vec![],
                        full_run: true,
                    },
                )),
            }
        })
        .collect();

    // Test modules can also satisfy optional imports. Look for consumers only
    // when a new test module appears, keeping unchanged runs on the fast path.
    let additions: std::collections::HashSet<&str> = changed_entries
        .iter()
        .filter(|(file, change)| !change.full_run && !baselines.contains_key(file))
        .filter_map(|(file, _)| Path::new(file).file_stem()?.to_str())
        .collect();
    let imports_added = !additions.is_empty()
        && python_files.par_iter().any(|file| {
            let Some(relative) = relative_key(file, &root) else {
                return true;
            };
            if !baselines.contains_key(relative.as_ref()) {
                return false;
            }
            std::fs::read_to_string(file).map_or(true, |source| {
                source
                    .split(|c: char| c != '_' && !c.is_alphanumeric())
                    .any(|word| additions.contains(word))
            })
        });

    // Separate modified files from changed blocks
    let mut modified = deleted_files(project_root, baselines, &python_files);
    let mut requires_full_run = directory_link || imports_added || !modified.is_empty();
    let mut changed_blocks = HashMap::new();

    for (file, change) in changed_entries {
        requires_full_run |= change.full_run || is_test_support(Path::new(&file));
        modified.push(file.clone());
        if !change.checksums.is_empty() {
            changed_blocks.insert(file, change.checksums);
        }
    }

    Ok(ChangedFiles {
        modified,
        changed_blocks,
        requires_full_run,
    })
}

struct FileChange {
    checksums: Vec<i32>,
    full_run: bool,
}

/// Check if a file has changed using the pre-loaded baseline.
///
/// This version takes a pre-loaded HashMap of baselines for parallel processing.
/// `rel_filename` is the path relative to project root, used for DB lookups and return values.
/// `path` is the absolute path, used for file I/O operations.
fn check_file_changed_with_baseline(
    baselines: &HashMap<String, Fingerprint>,
    path: &Path,
    rel_filename: &str,
) -> Result<Option<FileChange>> {
    // Get baseline fingerprint from pre-loaded map (keyed by relative path)
    let stored_fp = match baselines.get(rel_filename) {
        Some(fp) => fp,
        None => {
            // A new module can shadow an import or make an optional import
            // succeed. Existing tests have no coverage of this path yet.
            let current_fp = calculate_fingerprint_internal(path.to_string_lossy().as_ref())?;
            return Ok(Some(FileChange {
                full_run: !is_test_module(path) || current_fp.checksums.is_empty(),
                checksums: current_fp.checksums,
            }));
        }
    };

    // Checkouts and file copies may preserve timestamps across content changes.
    let content = std::fs::read(path)?;
    if blake3::hash(&content).to_hex().as_str() == stored_fp.file_hash {
        return Ok(None);
    }

    let current_blocks = parse_module_internal(std::str::from_utf8(&content)?)
        .map_err(|e| anyhow::anyhow!("Parse error in {}: {}", rel_filename, e))?;

    let current_checksums: Vec<i32> = current_blocks.iter().map(|b| b.checksum).collect();

    if current_checksums == stored_fp.checksums {
        // Checksums unchanged - semantically equivalent (e.g., only whitespace/comments changed)
        return Ok(None);
    }

    // Find which specific blocks changed
    let changed_checksums = find_changed_checksums(&stored_fp.checksums, &current_checksums);

    // Block zero covers module-level code, including imported values and class
    // attributes evaluated before pytest starts collecting per-test coverage.
    // Other modules can import these values even from a test module.
    let module_changed = current_checksums.first() != stored_fp.checksums.first();
    Ok(Some(FileChange {
        checksums: changed_checksums,
        full_run: stored_fp.checksums.is_empty() || module_changed,
    }))
}

/// A test module outside the collection scope can still export helpers,
/// fixtures or constants to a selected test. Fingerprint all project files.
struct SourceScan {
    // Use the very same root for walking and deriving relative keys. On
    // macOS /var and /private/var can identify the same checkout.
    root: PathBuf,
    files: Vec<PathBuf>,
    directory_link: bool,
}

/// A symlink to a temporary output directory inside the checkout (for example
/// pytest's basetemp) doesn't hide source code. Never traverse external links.
fn link_may_hide_sources(path: &Path, root: &Path) -> bool {
    let Ok(target) = path.canonicalize() else {
        return true;
    };
    if !target.starts_with(root) {
        return true;
    }
    WalkDir::new(target).into_iter().any(|entry| {
        entry.map_or(true, |entry| {
            entry.file_type().is_symlink()
                || entry.path().extension().is_some_and(|ext| ext == "py")
        })
    })
}

enum SourceEntry {
    Directory(PathBuf),
    File(PathBuf),
    DirectoryLink,
}

fn source_entry(
    entry: std::io::Result<std::fs::DirEntry>,
    root: &Path,
    preflight: bool,
) -> Result<Option<SourceEntry>> {
    let entry = entry?;
    let kind = entry.file_type()?;
    let filename = entry.file_name();
    let name = filename.to_string_lossy();
    if (name.starts_with('.') || name == "node_modules") && (!preflight || kind.is_dir()) {
        return Ok(None);
    }
    // Before conftest loading, defer to pytest for default text doctests
    // and also check for Python files inside __pycache__ and visible venvs.
    if preflight && name.starts_with("test") && name.ends_with(".txt") {
        anyhow::bail!("A text doctest requires collection");
    }
    if !preflight && name == "__pycache__" {
        return Ok(None);
    }
    if kind.is_dir() {
        let path = entry.path();
        if !preflight && path.join("pyvenv.cfg").exists() {
            return Ok(None);
        }
        return Ok(Some(SourceEntry::Directory(path)));
    }
    if kind.is_symlink() && !entry.path().is_file() {
        // Never follow directory links out of the checkout.
        return Ok((preflight || link_may_hide_sources(&entry.path(), root))
            .then_some(SourceEntry::DirectoryLink));
    }
    if (kind.is_file() || kind.is_symlink())
        && Path::new(&filename)
            .extension()
            .is_some_and(|ext| ext == "py")
    {
        return Ok(Some(SourceEntry::File(entry.path())));
    }
    Ok(None)
}

/// Walk subtrees independently. Close each parent directory before visiting
/// its children and propagate any read error to the caller.
fn scan_python_files(root: &str, preflight: bool) -> Result<SourceScan> {
    let root = std::fs::canonicalize(root)?;
    let directory_link = AtomicBool::new(false);
    let start = Ok(SourceEntry::Directory(root.clone()));
    let files = rayon::iter::walk_tree_prefix(start, |node| {
        let Ok(SourceEntry::Directory(dir)) = node else {
            return Vec::new();
        };
        let entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(error) => return vec![Err(error.into())],
        };
        entries
            .filter_map(|entry| source_entry(entry, &root, preflight).transpose())
            .collect()
    })
    .filter_map(|node| match node {
        Ok(SourceEntry::File(file)) => Some(Ok(file)),
        Ok(SourceEntry::Directory(_)) => None,
        Ok(SourceEntry::DirectoryLink) => {
            directory_link.store(true, Ordering::Relaxed);
            None
        }
        Err(error) => Some(Err(error)),
    })
    .collect::<Result<_>>()?;

    Ok(SourceScan {
        root,
        files,
        directory_link: directory_link.into_inner(),
    })
}

/// Return zero on a partial or incompatible snapshot to defer to pytest.
#[pyfunction]
pub fn unchanged_test_count(
    db_path: &str,
    root: &str,
    required: HashMap<String, String>,
) -> PyResult<usize> {
    let snapshot = SelectionSnapshot::read(db_path, &required)
        .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
    let Some(snapshot) = snapshot else {
        return Ok(0);
    };
    Ok(if sources_unchanged(root, snapshot.hashes) {
        snapshot.tests
    } else {
        0
    })
}

/// Compare bytes, including comments and encoding declarations. Even a change
/// that preserves AST checksums can make a module fail at import time.
#[pyfunction]
pub fn sources_unchanged(root: &str, hashes: HashMap<String, String>) -> bool {
    read_sources(|| check_sources(root, &hashes))
}

fn check_sources(root: &str, hashes: &HashMap<String, String>) -> bool {
    let Ok(scan) = scan_python_files(root, true) else {
        return false;
    };
    if scan.directory_link || scan.files.is_empty() || scan.files.len() != hashes.len() {
        return false;
    }
    scan.files.par_iter().all(|path| {
        let Some(name) = relative_key(path, &scan.root) else {
            return false;
        };
        let Some(expected) = hashes.get(name.as_ref()) else {
            return false;
        };
        std::fs::read(path).is_ok_and(|bytes| blake3::hash(&bytes).to_hex().as_str() == expected)
    })
}

/// Find which OLD checksums were removed/modified (these indicate blocks that changed)
///
/// Returns the OLD checksums that are no longer present in the new version.
/// These are the checksums that tests may have used, so any test that used
/// these blocks should be re-run to verify the changes.
fn find_changed_checksums(old_checksums: &[i32], new_checksums: &[i32]) -> Vec<i32> {
    let new_set: std::collections::HashSet<i32> = new_checksums.iter().copied().collect();

    // Return OLD checksums that are no longer in the new version
    // These represent blocks that were removed or modified
    old_checksums
        .iter()
        .copied()
        .filter(|checksum| !new_set.contains(checksum))
        .collect()
}

/// Match code objects started during collection or shared fixture setup
/// to the same checksums as change detection. An empty result for a file
/// means the caller must invalidate the full scope on any edit to it.
#[pyfunction]
pub fn shared_checksums(
    root: &str,
    calls: HashMap<String, Vec<(usize, String)>>,
) -> HashMap<String, Vec<i32>> {
    calls
        .into_par_iter()
        .map(|(filename, locations)| {
            let path = Path::new(root).join(&filename);
            let matches = std::fs::read_to_string(path)
                .ok()
                .and_then(|code| parse_module_internal(&code).ok())
                .and_then(|blocks| match_calls(&blocks, &locations))
                .unwrap_or_default();
            (filename, matches)
        })
        .collect()
}

fn match_calls(blocks: &[Block], calls: &[(usize, String)]) -> Option<Vec<i32>> {
    let mut result = Vec::new();
    for (line, name) in calls {
        let functions = blocks.iter().filter(|b| {
            matches!(b.block_type.as_str(), "function" | "async_function")
                && b.start_line <= *line
                && *line <= b.end_line
        });
        // co_firstlineno includes decorators. Nested functions and synthetic
        // comprehensions are also covered by their enclosing function.
        let mut matched = false;
        for block in functions {
            if block.name == *name || name.starts_with('<') || name == "__annotate__" {
                result.push(block.checksum);
                matched = true;
            }
        }
        if !matched {
            match name.as_str() {
                // Top-level expressions and annotation thunks are represented
                // by the module checksum, which includes class attributes.
                "__annotate__" | "<lambda>" | "<genexpr>" | "<listcomp>" | "<dictcomp>"
                | "<setcomp>" => {
                    result.push(blocks.first()?.checksum);
                }
                _ => return None,
            }
        }
    }
    result.sort_unstable();
    result.dedup();
    Some(result)
}

/// Process coverage data and return filtered fingerprints
///
/// This function does the heavy lifting of coverage processing in Rust with
/// parallel processing for better performance. It:
/// 1. Filters files (only .py files in project)
/// 2. Calculates fingerprints for each file (using cache if provided)
/// 3. Filters blocks to only those that were executed (block-level granularity)
/// 4. Returns fingerprints with only executed blocks
///
/// # Arguments
/// * `coverage_data` - Map of filename -> list of executed line numbers
/// * `project_root` - Root directory of the project
/// * `test_file` - Path to the current test file
/// * `verbose` - Whether to print debug information
/// * `scope_paths` - Pytest collection scope, retained for API compatibility
/// * `cache` - Optional FingerprintCache to avoid re-parsing files
///
/// # Returns
/// * List of Fingerprint objects with only executed blocks
#[pyfunction]
#[pyo3(signature = (coverage_data, project_root, test_file, verbose, scope_paths, cache=None))]
pub fn process_coverage_data(
    coverage_data: HashMap<String, Vec<usize>>,
    project_root: &str,
    test_file: &str,
    verbose: bool,
    scope_paths: Vec<String>,
    cache: Option<&crate::fingerprint_cache::FingerprintCache>,
) -> PyResult<Vec<Fingerprint>> {
    let _ = scope_paths;
    let (fingerprints, _) =
        process_coverage_with_shared(coverage_data, project_root, test_file, verbose, cache, None);
    Ok(fingerprints)
}

/// Flag a cache miss whose callees were not captured by runtime monitoring.
#[pyfunction]
#[pyo3(signature = (coverage_data, project_root, test_file, verbose, cache=None, tracked=None))]
pub fn process_coverage_with_shared(
    mut coverage_data: HashMap<String, Vec<usize>>,
    project_root: &str,
    test_file: &str,
    verbose: bool,
    cache: Option<&crate::fingerprint_cache::FingerprintCache>,
    tracked: Option<HashMap<String, HashSet<usize>>>,
) -> (Vec<Fingerprint>, bool) {
    let project_root_path = Path::new(project_root);
    let test_file_key = relative_key(Path::new(test_file), project_root_path);
    let shared = AtomicBool::new(false);

    // A cold parse benefits from wide parallelism. Once the cache is warm,
    // cap the fan-out on large pools without limiting work stealing on
    // smaller machines. A handful of cache hits is cheaper on this thread.
    let warm = cache.is_some_and(|cache| cache.size() > 0);
    let workers = rayon::current_num_threads();
    let chunk_size = if warm && workers > 8 {
        coverage_data.len().div_ceil(8).max(4)
    } else {
        1
    };
    let process = |(filename, executed_lines): (&String, &mut Vec<usize>)| {
        let filepath = Path::new(filename);

        let relative = relative_key(filepath, project_root_path)?;
        if filepath.extension().and_then(|s| s.to_str()) != Some("py") {
            return None;
        }

        let fingerprint = match cache {
            Some(c) => c.get_or_calculate_internal(filename),
            None => calculate_fingerprint_internal(filename).map(Arc::new),
        };
        let fp = match fingerprint {
            Ok(fp) => fp,
            Err(e) => {
                if verbose {
                    eprintln!(
                        "⚠ pytest-difftest: Could not fingerprint {}: {}",
                        filename, e
                    );
                }
                return None;
            }
        };
        let Some(blocks) = &fp.blocks else {
            return Some((*fp).clone());
        };
        let monitored = tracked.as_ref().and_then(|seen| seen.get(filename));
        let (checksums, cached) = covered_checksums(blocks, executed_lines, monitored);
        if cached {
            shared.store(true, Ordering::Relaxed);
        }
        // Support files can contain caches. Edits to those files already
        // trigger a full run, so they do not need a per-test database link.
        if test_file_key.as_ref() != Some(&relative)
            && is_test_support(Path::new(relative.as_ref()))
        {
            return None;
        }
        if checksums.is_empty() {
            if verbose {
                eprintln!("[DEBUG] {}: No blocks executed (skipping)", filename);
            }
            return None;
        }

        if verbose {
            eprintln!(
                "[DEBUG] {}: {}/{} blocks executed",
                filename,
                checksums.len(),
                blocks.len()
            );
        }

        Some(Fingerprint {
            filename: relative.into_owned(),
            checksums,
            file_hash: fp.file_hash.clone(),
            mtime: fp.mtime,
            blocks: None, // Don't need to store full blocks in DB
        })
    };
    let fingerprints =
        if workers == 1 || coverage_data.len() < 2 || (warm && coverage_data.len() < 8) {
            coverage_data.iter_mut().filter_map(process).collect()
        } else {
            coverage_data
                .iter_mut()
                .collect::<Vec<_>>()
                .into_par_iter()
                .with_min_len(chunk_size)
                .filter_map(process)
                .collect()
        };
    (fingerprints, shared.into_inner())
}

/// Check the first executed line at or after each body instead of scanning
/// every line in every block. Decorators and signatures run at import time.
fn covered_checksums(
    blocks: &[Block],
    executed_lines: &mut [usize],
    monitored: Option<&HashSet<usize>>,
) -> (Vec<i32>, bool) {
    executed_lines.sort_unstable();
    let mut cached = false;
    let checksums = blocks
        .iter()
        .filter_map(|block| {
            let i = executed_lines.partition_point(|&line| line < block.body_start_line);
            executed_lines
                .get(i)
                .filter(|&&line| line <= block.end_line)
                .map(|_| {
                    cached |=
                        block.cached && !monitored.is_some_and(|s| s.contains(&block.start_line));
                    block.checksum
                })
        })
        .collect();
    (checksums, cached)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn test_calculate_fingerprint() {
        let mut file = NamedTempFile::new().unwrap();
        writeln!(file, "def foo(): pass").unwrap();
        file.flush().unwrap();

        let path = file.path().to_str().unwrap();
        let fingerprint = calculate_fingerprint_internal(path).unwrap();

        assert_eq!(fingerprint.filename, path);
        assert_eq!(fingerprint.checksums.len(), 2); // module + function
        assert!(!fingerprint.file_hash.is_empty());
        assert!(fingerprint.mtime > 0.0);
    }

    #[test]
    fn test_fingerprint_hash_stability() {
        let mut file = NamedTempFile::new().unwrap();
        let source = "def add(a, b):\n    return a + b\n";
        writeln!(file, "{}", source).unwrap();
        file.flush().unwrap();

        let path = file.path().to_str().unwrap();

        let fp1 = calculate_fingerprint_internal(path).unwrap();
        let fp2 = calculate_fingerprint_internal(path).unwrap();

        assert_eq!(fp1.file_hash, fp2.file_hash);
        assert_eq!(fp1.checksums, fp2.checksums);
    }

    #[test]
    fn test_filter_executed_blocks_only_def_line_not_executed() {
        // Simulates import-time coverage: only the `def` line (line 2) is covered,
        // but the body starts at line 3. The function should NOT be considered executed.
        let blocks = vec![Block {
            start_line: 2,
            end_line: 4,
            checksum: 111,
            name: "get_active_announcements".to_string(),
            block_type: "function".to_string(),
            body_start_line: 3,
            cached: true,
        }];
        // Only the def line (2) was executed (import-time registration)
        let (result, shared) = covered_checksums(&blocks, &mut [2], None);
        assert!(!shared);
        assert!(
            result.is_empty(),
            "Function with only def line covered should NOT be considered executed"
        );
    }

    #[test]
    fn test_filter_executed_blocks_body_line_executed() {
        // When a body line is covered, the function IS considered executed.
        let blocks = vec![Block {
            start_line: 2,
            end_line: 4,
            checksum: 111,
            name: "get_active_announcements".to_string(),
            block_type: "function".to_string(),
            body_start_line: 3,
            cached: true,
        }];
        // Body line 3 was executed (function was actually called)
        let (result, shared) = covered_checksums(&blocks, &mut [2, 3], None);
        assert!(shared);
        let (_, observed) = covered_checksums(&blocks, &mut [3], Some(&HashSet::from([2])));
        assert!(!observed);
        assert_eq!(
            result.len(),
            1,
            "Function with body line covered should be considered executed"
        );
        assert_eq!(result[0], 111);
    }

    #[test]
    fn test_filter_executed_blocks_decorator_not_counted() {
        // Decorator on line 1, def on line 2, body starts line 3.
        // Only decorator + def lines covered → not executed.
        let blocks = vec![Block {
            start_line: 1,
            end_line: 5,
            checksum: 222,
            name: "decorated_func".to_string(),
            block_type: "function".to_string(),
            body_start_line: 3,
            cached: false,
        }];
        let (result, _) = covered_checksums(&blocks, &mut [1, 2], None);
        assert!(
            result.is_empty(),
            "Decorator + def line coverage should not count as executed"
        );
    }

    #[test]
    fn test_filter_executed_blocks_class_def_line_counted() {
        // Class body_start_line = class def line (skipping decorator).
        // The class def line IS executed at import time, so covering it counts.
        let blocks = vec![Block {
            start_line: 1, // decorator line
            end_line: 10,
            checksum: 333,
            name: "MyClass".to_string(),
            block_type: "class".to_string(),
            body_start_line: 2, // class def line
            cached: false,
        }];
        // Only decorator line covered → not executed
        let (result, _) = covered_checksums(&blocks, &mut [1], None);
        assert!(
            result.is_empty(),
            "Decorated class with only decorator covered should NOT be executed"
        );

        // Class def line covered → executed
        let (result, shared) = covered_checksums(&blocks, &mut [1, 2], None);
        assert!(!shared);
        assert_eq!(
            result.len(),
            1,
            "Class with def line covered should be considered executed"
        );
    }

    #[test]
    fn preflight_requires_the_same_paths_and_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let path = root.join("test_ok.py");
        let code = b"def test_ok(): pass";
        std::fs::write(&path, code).unwrap();
        let hashes = HashMap::from([("test_ok.py".to_string(), blake3::hash(code).to_string())]);
        let unchanged = || sources_unchanged(root.to_str().unwrap(), hashes.clone());
        assert!(unchanged());

        std::fs::write(&path, b"# coding: invalid\ndef test_ok(): pass").unwrap();
        assert!(!unchanged());
        std::fs::write(&path, code).unwrap();
        let moved = root.join("test_moved.py");
        std::fs::rename(&path, &moved).unwrap();
        assert!(!unchanged());
        std::fs::rename(&moved, &path).unwrap();
        assert!(unchanged());
        std::fs::write(root.join("test_notes.txt"), ">>> 1 + 1\n3").unwrap();
        assert!(!unchanged());
    }

    #[test]
    fn scan_checks_every_subtree_with_one_or_many_threads() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let mut hashes = HashMap::new();
        for i in 0..64 {
            let relative = format!("pkg_{i}/nested/code.py");
            let path = root.join(&relative);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let code = format!("VALUE = {i}");
            std::fs::write(&path, &code).unwrap();
            hashes.insert(relative, blake3::hash(code.as_bytes()).to_string());
        }
        let name = root.to_str().unwrap();
        let extra = root.join("pkg_42/nested/test_notes.txt");
        for threads in [1, 4] {
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(threads)
                .build()
                .unwrap();
            pool.install(|| {
                assert!(sources_unchanged(name, hashes.clone()));
                std::fs::write(&extra, ">>> 1 + 1\n3").unwrap();
                assert!(!sources_unchanged(name, hashes.clone()));
                assert_eq!(
                    scan_python_files(name, false).unwrap().files.len(),
                    hashes.len()
                );
                std::fs::remove_file(&extra).unwrap();
            });
        }
    }

    #[test]
    fn test_find_python_files_skips_venv() {
        let dir = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(dir.path()).unwrap().join(".checkout");
        std::fs::create_dir_all(&root).unwrap();

        // Create a normal Python file
        let src_dir = root.join("src");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::write(src_dir.join("app.py"), "pass").unwrap();

        // Create a venv with pyvenv.cfg marker
        let venv_dir = root.join("venv");
        std::fs::create_dir_all(venv_dir.join("lib")).unwrap();
        std::fs::write(venv_dir.join("pyvenv.cfg"), "home = /usr/bin").unwrap();
        std::fs::write(venv_dir.join("lib").join("site.py"), "pass").unwrap();

        let files = scan_python_files(root.to_str().unwrap(), false)
            .unwrap()
            .files;
        let filenames: Vec<String> = files
            .iter()
            .map(|p| p.file_name().unwrap().to_string_lossy().to_string())
            .collect();

        assert!(
            filenames.contains(&"app.py".to_string()),
            "Should include normal Python file"
        );
        assert!(
            !filenames.contains(&"site.py".to_string()),
            "Should skip venv Python files"
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_volume_prefixes_preserve_root_boundaries() {
        for (path, root) in [
            (r"\\?\D:\repo\pkg\mod.py", r"d:\repo"),
            (r"d:\repo\pkg\mod.py", r"\\?\D:\repo"),
            (r"\\?\UNC\host\share\repo\pkg\mod.py", r"\\host\share\repo"),
        ] {
            assert_eq!(make_relative(path, root), "pkg/mod.py");
        }
        for path in [r"\\?\E:\repo\mod.py", r"\\?\D:\repo2\mod.py"] {
            assert_eq!(make_relative(path, r"D:\repo"), path);
        }
    }

    #[test]
    fn test_make_relative() {
        // Standard case: path under project root
        assert_eq!(
            make_relative("/home/user/project/src/main.py", "/home/user/project"),
            "src/main.py"
        );

        // Path equals project root (edge case)
        assert_eq!(
            make_relative("/home/user/project", "/home/user/project"),
            ""
        );

        // Path not under project root: falls back to absolute
        assert_eq!(
            make_relative("/other/path/file.py", "/home/user/project"),
            "/other/path/file.py"
        );

        // Trailing slash on project root
        assert_eq!(
            make_relative("/home/user/project/src/main.py", "/home/user/project/"),
            "src/main.py"
        );
    }
}
