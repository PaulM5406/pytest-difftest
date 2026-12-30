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
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;
use walkdir::WalkDir;

use crate::database::PytestDiffDatabase;
use crate::parser::parse_module_internal;
use crate::types::{Block, ChangedFiles, Fingerprint};

/// Convert an absolute path to a relative path by stripping the project root prefix.
/// Falls back to the original path if it doesn't start with project_root.
fn make_relative(abs_path: &str, project_root: &str) -> String {
    Path::new(abs_path)
        .strip_prefix(project_root)
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_else(|_| abs_path.to_string())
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
/// * `scope_paths` - List of directory paths to limit the scope (e.g., ["tests/unit/"])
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
    scope_paths: Vec<String>,
    force: bool,
) -> Result<usize> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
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
    let python_files = find_python_files(project_root, &scope_paths)?;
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
/// * `scope_paths` - List of directory paths to limit the scope (e.g., ["tests/unit/"])
///
/// # Returns
/// * ChangedFiles containing list of modified files and changed blocks
#[pyfunction]
pub fn detect_changes(
    db_path: &str,
    project_root: &str,
    scope_paths: Vec<String>,
) -> PyResult<ChangedFiles> {
    let changes = detect_changes_internal(db_path, project_root, scope_paths).map_err(|e| {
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
        if let Ok(relative) = path.strip_prefix(root) {
            baselines.remove(relative.to_string_lossy().as_ref());
        }
    }

    // Only check paths missing from the scan. A narrower pytest invocation can
    // hide existing test files, which must stay in the shared baseline.
    baselines
        .into_keys()
        .filter(|name| matches!(root.join(name).try_exists(), Ok(false)))
        .collect()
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
    scope_paths: Vec<String>,
) -> Result<ChangedFiles> {
    // Open database
    let db = PytestDiffDatabase::open(db_path)?;

    // Find all Python files in the project
    let python_files = find_python_files(project_root, &scope_paths)?;

    // Load ALL baselines in a single query (much faster than N queries)
    let baselines = db.get_all_baseline_fingerprints()?;

    // Process files in PARALLEL using rayon
    // Now that we have all baselines in memory, we don't need DB access per file
    let changed_entries: Vec<_> = python_files
        .par_iter()
        .filter_map(|path| {
            let abs_path = path.to_string_lossy().to_string();
            let rel_path = make_relative(&abs_path, project_root);
            match check_file_changed_with_baseline(&baselines, path, &rel_path) {
                Ok(Some(change)) => Some((rel_path, change)),
                Ok(None) => None,
                Err(_) => Some((
                    rel_path,
                    FileChange {
                        checksums: vec![],
                        full_run: true,
                    },
                )),
            }
        })
        .collect();

    // Separate modified files from changed blocks
    let mut modified = deleted_files(project_root, baselines, &python_files);
    let mut requires_full_run = !modified.is_empty();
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
            // No baseline for this file - it's new, treat as changed
            // Parse to get checksums so new tests in this file can be selected
            let current_fp = calculate_fingerprint_internal(path.to_string_lossy().as_ref())?;
            return Ok(Some(FileChange {
                full_run: current_fp.checksums.is_empty(),
                checksums: current_fp.checksums,
            }));
        }
    };

    // Checkouts and file copies may preserve timestamps across content changes.
    let content = std::fs::read_to_string(path)?;
    if blake3::hash(content.as_bytes()).to_hex().as_str() == stored_fp.file_hash {
        return Ok(None);
    }

    let current_blocks = parse_module_internal(&content)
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
    let module_changed = current_checksums.first() != stored_fp.checksums.first();
    Ok(Some(FileChange {
        checksums: changed_checksums,
        full_run: stored_fp.checksums.is_empty() || (module_changed && !is_test_module(path)),
    }))
}

/// Find all Python files in a directory
///
/// Scope paths only apply to test files - source files are always included.
/// This ensures that when running a subset of tests, we still track all source
/// file dependencies.
fn find_python_files(root: &str, scope_paths: &[String]) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();

    // Convert root to absolute path
    let root_path = std::fs::canonicalize(root).unwrap_or_else(|_| PathBuf::from(root));

    // Convert scope paths to absolute PathBufs for comparison
    let scope_paths_abs: Vec<PathBuf> = scope_paths
        .iter()
        .map(|p| {
            let path = PathBuf::from(p);
            std::fs::canonicalize(&path).unwrap_or(path)
        })
        .collect();

    for entry in WalkDir::new(&root_path)
        .follow_links(false)
        .into_iter()
        .filter_entry(|e| {
            // Skip hidden directories and common non-source directories
            let name = e.file_name().to_string_lossy();
            if name.starts_with('.') || name == "__pycache__" || name == "node_modules" {
                return false;
            }
            // Skip Python virtual environments (identified by pyvenv.cfg marker)
            if e.file_type().is_dir() && e.path().join("pyvenv.cfg").exists() {
                return false;
            }
            true
        })
    {
        let entry = entry?;
        let path = entry.path();

        // Only include .py files
        if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("py") {
            // Store absolute path
            let abs_path = if path.is_absolute() {
                path.to_path_buf()
            } else {
                std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
            };

            // Shared helpers and parent conftest.py files can affect any scope.
            if is_test_module(&abs_path) && !scope_paths_abs.is_empty() {
                let in_scope = scope_paths_abs
                    .iter()
                    .any(|scope| abs_path.starts_with(scope));
                if !in_scope {
                    continue; // Skip test files outside scope
                }
            }

            files.push(abs_path);
        }
    }

    Ok(files)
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

/// Process coverage data and return filtered fingerprints
///
/// This function does the heavy lifting of coverage processing in Rust with
/// parallel processing for better performance. It:
/// 1. Filters files (only .py files in project, excludes other test files)
/// 2. Calculates fingerprints for each file (using cache if provided)
/// 3. Filters blocks to only those that were executed (block-level granularity)
/// 4. Returns fingerprints with only executed blocks
///
/// # Arguments
/// * `coverage_data` - Map of filename -> list of executed line numbers
/// * `project_root` - Root directory of the project
/// * `test_file` - Path to the current test file (to filter out other test files)
/// * `verbose` - Whether to print debug information
/// * `scope_paths` - List of directory paths to limit the scope (e.g., ["tests/unit/"])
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
    let fingerprints = process_coverage_data_internal(
        coverage_data,
        project_root,
        test_file,
        verbose,
        scope_paths,
        cache,
    )
    .map_err(|e| {
        pyo3::exceptions::PyRuntimeError::new_err(format!("Failed to process coverage data: {}", e))
    })?;

    Ok(fingerprints)
}

fn process_coverage_data_internal(
    coverage_data: HashMap<String, Vec<usize>>,
    project_root: &str,
    test_file: &str,
    verbose: bool,
    scope_paths: Vec<String>,
    cache: Option<&crate::fingerprint_cache::FingerprintCache>,
) -> Result<Vec<Fingerprint>> {
    let project_root_path = Path::new(project_root);
    let test_file_path = Path::new(test_file);

    // Convert scope paths to absolute PathBufs for comparison
    // If scope_paths is empty, use project_root as the default scope
    let scope_paths_abs: Vec<PathBuf> = if scope_paths.is_empty() {
        vec![std::fs::canonicalize(project_root_path)
            .unwrap_or_else(|_| project_root_path.to_path_buf())]
    } else {
        scope_paths
            .iter()
            .map(|p| {
                let path = PathBuf::from(p);
                std::fs::canonicalize(&path).unwrap_or(path)
            })
            .collect()
    };

    // Process files in parallel with rayon
    let fingerprints: Vec<Fingerprint> = coverage_data
        .par_iter()
        .filter_map(|(filename, executed_lines)| {
            let filepath = Path::new(filename);

            // 1. File filtering - only include relevant Python files
            if !should_process_file(
                filepath,
                project_root_path,
                test_file_path,
                &scope_paths_abs,
            ) {
                return None;
            }

            // 2. Calculate fingerprint with all blocks (use cache if available)
            let fp = match cache {
                Some(c) => match c.get_or_calculate_internal(filename) {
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
                },
                None => match calculate_fingerprint_internal(filename) {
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
                },
            };

            // 3. Filter blocks to only those that were executed
            let blocks = match &fp.blocks {
                Some(blocks) => blocks,
                None => return Some(fp), // No blocks info - use full fingerprint
            };

            let executed_lines_set: HashSet<usize> = executed_lines.iter().copied().collect();
            let executed_blocks = filter_executed_blocks_rust(blocks, &executed_lines_set);

            if executed_blocks.is_empty() {
                if verbose {
                    eprintln!("[DEBUG] {}: No blocks executed (skipping)", filename);
                }
                return None;
            }

            if verbose {
                eprintln!(
                    "[DEBUG] {}: {}/{} blocks executed",
                    filename,
                    executed_blocks.len(),
                    blocks.len()
                );
            }

            // 4. Create filtered fingerprint with only executed blocks
            let filtered_checksums: Vec<i32> = executed_blocks.iter().map(|b| b.checksum).collect();

            Some(Fingerprint {
                filename: make_relative(&fp.filename, project_root),
                checksums: filtered_checksums,
                file_hash: fp.file_hash,
                mtime: fp.mtime,
                blocks: None, // Don't need to store full blocks in DB
            })
        })
        .collect();

    Ok(fingerprints)
}

/// Check if a file should be processed based on filtering rules
fn should_process_file(
    filepath: &Path,
    project_root: &Path,
    test_file: &Path,
    scope_paths: &[PathBuf],
) -> bool {
    // Must be a .py file
    if filepath.extension().and_then(|s| s.to_str()) != Some("py") {
        return false;
    }

    // Must be in the project root (use Path methods for cross-platform compatibility)
    if !filepath.starts_with(project_root) {
        return false;
    }

    // Determine if this is a test file
    // Use Path components for cross-platform compatibility (works on both / and \)
    let filename = filepath.file_name().and_then(|s| s.to_str()).unwrap_or("");
    let is_test_filename = filename.starts_with("test_") || filename.ends_with("_test.py");

    // Check if any parent directory is named "tests" or "test"
    let in_tests_dir = filepath.components().any(|c| {
        if let std::path::Component::Normal(name) = c {
            let name_str = name.to_string_lossy();
            name_str == "tests" || name_str == "test"
        } else {
            false
        }
    });

    let is_test_file = is_test_filename || in_tests_dir;
    let is_current_test_file = filepath == test_file;

    // Scope paths only apply to test files, not source files
    // Source files that are dependencies should always be tracked
    if is_test_file {
        // For test files: only include the current test file being executed
        // This prevents coverage contamination where test collection
        // causes all tests to depend on all test files
        if !is_current_test_file {
            return false;
        }
        // For the current test file, check scope (if running a subset of tests)
        if !scope_paths.is_empty() {
            let in_scope = scope_paths.iter().any(|scope| filepath.starts_with(scope));
            if !in_scope {
                return false;
            }
        }
    }
    // Source files are always included (if they're in project root)

    true
}

/// Filter blocks to only those where at least one line was executed
///
/// This implements block-level granularity in Rust for performance:
/// - Only blocks that were actually executed are tracked as dependencies
/// - If function_a() is never called, changing it won't re-run this test
///
/// # Arguments
/// * `blocks` - List of Block objects with start_line/end_line
/// * `executed_lines` - Set of line numbers that were executed
///
/// # Returns
/// * Vec of Block objects that were executed
fn filter_executed_blocks_rust(blocks: &[Block], executed_lines: &HashSet<usize>) -> Vec<Block> {
    blocks
        .iter()
        .filter(|block| {
            // Check if any line in this block's BODY was executed.
            // We use body_start_line instead of start_line to skip decorators
            // and `def`/`class` signature lines, which Python executes at import
            // time. This prevents false positives where importing a module makes
            // all functions appear "executed".
            (block.body_start_line..=block.end_line).any(|line| executed_lines.contains(&line))
        })
        .cloned()
        .collect()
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
        }];
        // Only the def line (2) was executed (import-time registration)
        let executed_lines: HashSet<usize> = [2].into_iter().collect();
        let result = filter_executed_blocks_rust(&blocks, &executed_lines);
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
        }];
        // Body line 3 was executed (function was actually called)
        let executed_lines: HashSet<usize> = [2, 3].into_iter().collect();
        let result = filter_executed_blocks_rust(&blocks, &executed_lines);
        assert_eq!(
            result.len(),
            1,
            "Function with body line covered should be considered executed"
        );
        assert_eq!(result[0].name, "get_active_announcements");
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
        }];
        let executed_lines: HashSet<usize> = [1, 2].into_iter().collect();
        let result = filter_executed_blocks_rust(&blocks, &executed_lines);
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
        }];
        // Only decorator line covered → not executed
        let executed_lines: HashSet<usize> = [1].into_iter().collect();
        let result = filter_executed_blocks_rust(&blocks, &executed_lines);
        assert!(
            result.is_empty(),
            "Decorated class with only decorator covered should NOT be executed"
        );

        // Class def line covered → executed
        let executed_lines: HashSet<usize> = [1, 2].into_iter().collect();
        let result = filter_executed_blocks_rust(&blocks, &executed_lines);
        assert_eq!(
            result.len(),
            1,
            "Class with def line covered should be considered executed"
        );
    }

    #[test]
    fn test_find_python_files_skips_venv() {
        // Create a temp directory with a non-hidden project root inside
        // (tempdir names start with '.' which would be skipped by filter_entry)
        let dir = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(dir.path()).unwrap().join("project");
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

        let files = find_python_files(root.to_str().unwrap(), &[]).unwrap();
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
