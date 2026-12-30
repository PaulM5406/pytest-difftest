// Python AST parser using RustPython's parser
//
// This module parses Python source code and extracts code blocks
// (functions, classes, modules) with their checksums.

use anyhow::Result;
use crc32fast::Hasher;
use pyo3::prelude::*;
use rustpython_parser::{
    ast::{self, Ranged},
    text_size::TextSize,
    Parse,
};
use rustpython_parser_core::source_code::RandomLocator;
use std::collections::HashMap;

use crate::types::Block;

/// Parse a Python module and extract all code blocks
///
/// # Arguments
/// * `source` - Python source code as a string
///
/// # Returns
/// * `PyResult<Vec<Block>>` - List of blocks found in the source
///
/// # Example
/// ```python
/// blocks = parse_module("def foo(): pass")
/// assert len(blocks) == 2  # module + function
/// ```
#[pyfunction]
pub fn parse_module(source: &str) -> PyResult<Vec<Block>> {
    let blocks = parse_module_internal(source).map_err(|e| {
        pyo3::exceptions::PySyntaxError::new_err(format!("Failed to parse Python code: {}", e))
    })?;

    Ok(blocks)
}

/// Only code evaluated while importing a module belongs in its checksum.
/// The AST marks where a body starts, even for one-line definitions and
/// signatures containing strings, brackets or comments.
#[derive(Default)]
struct ImportCode<'a> {
    hash: Hasher,
    references: Vec<&'a str>,
    functions: HashMap<&'a str, Vec<&'a str>>,
}

impl<'a> ImportCode<'a> {
    fn record(&mut self, text: &'a str) {
        self.hash.update(text.as_bytes());
        self.hash.update(&[0]);
    }

    fn references_in(&mut self, text: &'a str) {
        // Over-approximate references, including aliases and names in f-strings.
        self.references.extend(
            text.split(|c: char| c != '_' && !c.is_alphanumeric())
                .filter(|s| !s.is_empty()),
        );
    }

    fn visit(&mut self, source: &'a str, statements: &'a [ast::Stmt], owner: Option<&'a str>) {
        for stmt in statements {
            let (name, decorators, body) = match stmt {
                ast::Stmt::FunctionDef(f) => (&f.name, &f.decorator_list, &f.body),
                ast::Stmt::AsyncFunctionDef(f) => (&f.name, &f.decorator_list, &f.body),
                ast::Stmt::ClassDef(c) => (&c.name, &c.decorator_list, &c.body),
                _ => {
                    let text = &source[stmt.range()];
                    self.record(text);
                    self.references_in(text);
                    continue;
                }
            };
            let start = definition_start(stmt, decorators);
            let header = &source[usize::from(start)..usize::from(body[0].start())];
            self.record(header.trim_end());
            self.references_in(&source[usize::from(start)..usize::from(stmt.start())]);
            let signature = &source[usize::from(stmt.start())..usize::from(body[0].start())];
            if let Some((_, params)) = signature.split_once('(') {
                self.references_in(params);
            }
            if matches!(stmt, ast::Stmt::ClassDef(_)) {
                self.visit(source, body, Some(name.as_str()));
                self.record("<end class>");
            } else {
                let text = &source[stmt.range()];
                self.functions.entry(name.as_str()).or_default().push(text);
                // A cache hit bypasses the function body. Only the first
                // consumer sees coverage for this computation and its helpers.
                if has_cache_decorator(source, decorators) {
                    self.references.push(name.as_str());
                }
                // An import-time Order() calls its constructors implicitly.
                if let (Some(class), "__new__" | "__init__" | "__post_init__") =
                    (owner, name.as_str())
                {
                    self.functions.entry(class).or_default().push(text);
                }
            }
        }
    }

    fn checksum(mut self) -> i32 {
        // Coverage starts too late for calls such as LIMIT = load_limit().
        // Follow references to local helpers as well. Remove each function
        // once, so mutually recursive helpers cannot cause a loop.
        while let Some(name) = self.references.pop() {
            if let Some(definitions) = self.functions.remove(name) {
                for text in definitions {
                    self.record(text);
                    self.references_in(text);
                }
            }
        }
        self.hash.finalize() as i32
    }
}

fn has_cache_decorator(source: &str, decorators: &[ast::Expr]) -> bool {
    decorators.iter().any(|decorator| {
        source[decorator.range()]
            .split(|c: char| c != '_' && !c.is_alphanumeric())
            .any(|token| matches!(token, "cache" | "lru_cache" | "cached_property"))
    })
}

fn definition_start(stmt: &ast::Stmt, decorators: &[ast::Expr]) -> TextSize {
    decorators
        .first()
        .map_or_else(|| stmt.start(), |d| d.start())
}

/// Internal implementation that returns anyhow::Result
///
/// This must be used instead of `parse_module` for any code running inside
/// Rayon parallel iterators, because the #[pyfunction] version creates PyErr
/// objects which require the GIL — causing a deadlock when called from worker
/// threads while the main Python thread holds the GIL.
pub(crate) fn parse_module_internal(source: &str) -> Result<Vec<Block>> {
    // Parse the source code with RustPython's parser
    let parsed =
        ast::Suite::parse(source, "<string>").map_err(|e| anyhow::anyhow!("Parse error: {}", e))?;

    // Build a RandomLocator once for efficient offset-to-line lookups
    let mut locator = RandomLocator::new(source);

    let mut blocks = Vec::new();

    // Keep block zero for code that can run before test coverage starts.
    let mut import_code = ImportCode::default();
    // Python interprets an encoding declaration on the first two lines
    // before parsing the module. The AST alone discards these comments.
    for (index, line) in source.lines().take(2).enumerate() {
        if line.trim_start().starts_with('#')
            && (line.contains("coding:") || line.contains("coding="))
        {
            import_code.hash.update(&[index as u8]);
            import_code.record(line);
        }
    }
    import_code.visit(source, &parsed, None);
    let module_checksum = import_code.checksum();
    let line_count = source.lines().count();
    blocks.push(Block {
        start_line: 1,
        end_line: line_count.max(1),
        checksum: module_checksum,
        name: "<module>".to_string(),
        block_type: "module".to_string(),
        body_start_line: 1,
        cached: false,
    });

    // Extract blocks from AST
    extract_blocks_from_statements(&parsed, source, &mut blocks, &mut locator)?;

    Ok(blocks)
}

/// Recursively extract blocks from a list of statements
fn extract_blocks_from_statements(
    statements: &[ast::Stmt],
    source: &str,
    blocks: &mut Vec<Block>,
    locator: &mut RandomLocator,
) -> Result<()> {
    for stmt in statements {
        extract_block_from_statement(stmt, source, blocks, locator)?;
    }
    Ok(())
}

/// Extract a block for a function or async function definition
///
/// Shared logic for FunctionDef and AsyncFunctionDef: both use decorator_list
/// for start_line and body.first() for body_start_line.
#[allow(clippy::too_many_arguments)]
fn extract_callable_block(
    name: &str,
    block_type: &str,
    decorator_list: &[ast::Expr],
    body: &[ast::Stmt],
    stmt: &ast::Stmt,
    source: &str,
    blocks: &mut Vec<Block>,
    locator: &mut RandomLocator,
) -> Result<()> {
    let def_line = get_line_number(locator, stmt.start());
    // Include decorators in start_line so the checksum covers them
    let offset = definition_start(stmt, decorator_list);
    let start = get_line_number(locator, offset);
    let end = get_line_number(locator, stmt.end());
    let checksum = calculate_checksum(&source[usize::from(offset)..usize::from(stmt.end())]);

    // body_start_line = first line of the function body (skipping decorators + def)
    let body_start_line = body
        .first()
        .map(|s| get_line_number(locator, s.start()))
        .unwrap_or(def_line);

    blocks.push(Block {
        start_line: start,
        end_line: end,
        checksum,
        name: name.to_string(),
        block_type: block_type.to_string(),
        body_start_line,
        cached: has_cache_decorator(source, decorator_list),
    });

    // Extract nested blocks
    extract_blocks_from_statements(body, source, blocks, locator)?;
    Ok(())
}

/// Extract a block from a single statement
fn extract_block_from_statement(
    stmt: &ast::Stmt,
    source: &str,
    blocks: &mut Vec<Block>,
    locator: &mut RandomLocator,
) -> Result<()> {
    match stmt {
        ast::Stmt::FunctionDef(func_def) => {
            extract_callable_block(
                &func_def.name,
                "function",
                &func_def.decorator_list,
                &func_def.body,
                stmt,
                source,
                blocks,
                locator,
            )?;
        }
        ast::Stmt::AsyncFunctionDef(async_func_def) => {
            extract_callable_block(
                &async_func_def.name,
                "async_function",
                &async_func_def.decorator_list,
                &async_func_def.body,
                stmt,
                source,
                blocks,
                locator,
            )?;
        }
        ast::Stmt::ClassDef(class_def) => {
            let def_line = get_line_number(locator, stmt.start());
            let offset = definition_start(stmt, &class_def.decorator_list);
            let start = get_line_number(locator, offset);
            let end = get_line_number(locator, stmt.end());

            // Changing one method must not invalidate every sibling method.
            // Class attributes are already part of the module checksum.
            let header = &source[usize::from(offset)..usize::from(class_def.body[0].start())];
            let checksum = calculate_checksum(header.trim_end());

            // Class body IS executed at import time, so body_start_line = class def
            // line (skip decorators only, keep the `class` line).
            blocks.push(Block {
                start_line: start,
                end_line: end,
                checksum,
                name: class_def.name.to_string(),
                block_type: "class".to_string(),
                body_start_line: def_line,
                cached: false,
            });

            let first_member = blocks.len();
            extract_blocks_from_statements(&class_def.body, source, blocks, locator)?;
            // Identical method bodies in different classes need distinct keys.
            for member in &mut blocks[first_member..] {
                let mut hasher = Hasher::new_with_initial(checksum as u32);
                hasher.update(&member.checksum.to_le_bytes());
                member.checksum = hasher.finalize() as i32;
            }
        }
        // Handle other statement types that may contain nested blocks
        ast::Stmt::If(if_stmt) => {
            extract_blocks_from_statements(&if_stmt.body, source, blocks, locator)?;
            extract_blocks_from_statements(&if_stmt.orelse, source, blocks, locator)?;
        }
        ast::Stmt::For(for_stmt) => {
            extract_blocks_from_statements(&for_stmt.body, source, blocks, locator)?;
            extract_blocks_from_statements(&for_stmt.orelse, source, blocks, locator)?;
        }
        ast::Stmt::While(while_stmt) => {
            extract_blocks_from_statements(&while_stmt.body, source, blocks, locator)?;
            extract_blocks_from_statements(&while_stmt.orelse, source, blocks, locator)?;
        }
        ast::Stmt::With(with_stmt) => {
            extract_blocks_from_statements(&with_stmt.body, source, blocks, locator)?;
        }
        ast::Stmt::Try(try_stmt) => {
            extract_blocks_from_statements(&try_stmt.body, source, blocks, locator)?;
            for handler in &try_stmt.handlers {
                match handler {
                    ast::ExceptHandler::ExceptHandler(h) => {
                        extract_blocks_from_statements(&h.body, source, blocks, locator)?;
                    }
                }
            }
            extract_blocks_from_statements(&try_stmt.orelse, source, blocks, locator)?;
            extract_blocks_from_statements(&try_stmt.finalbody, source, blocks, locator)?;
        }
        _ => {}
    }
    Ok(())
}

/// Convert TextSize to 1-indexed line number
fn get_line_number(
    locator: &mut RandomLocator,
    offset: rustpython_parser_core::text_size::TextSize,
) -> usize {
    let location = locator.locate(offset);
    location.row.get() as usize // Convert OneIndexed u32 to usize
}

/// Calculate CRC32 checksum for a string
///
/// Returns a signed i32 checksum
pub fn calculate_checksum(source: &str) -> i32 {
    let mut hasher = Hasher::new();
    hasher.update(source.as_bytes());
    hasher.finalize() as i32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_simple_function() {
        let source = r#"
def add(a, b):
    return a + b
"#;
        let blocks = parse_module_internal(source).unwrap();

        // Should have module + function
        assert!(blocks.len() >= 2);
        assert_eq!(blocks[0].name, "<module>");

        // Find the function block
        let func_block = blocks.iter().find(|b| b.name == "add").unwrap();
        assert_eq!(func_block.block_type, "function");
    }

    #[test]
    fn test_parse_class_with_methods() {
        let source = r#"
class Calculator:
    def add(self, a, b):
        return a + b

    def subtract(self, a, b):
        return a - b
"#;
        let blocks = parse_module_internal(source).unwrap();

        // Should have: module + class + 2 methods
        assert!(blocks.len() >= 4);
        assert!(blocks
            .iter()
            .any(|b| b.name == "Calculator" && b.block_type == "class"));
        assert!(blocks
            .iter()
            .any(|b| b.name == "add" && b.block_type == "function"));
        assert!(blocks
            .iter()
            .any(|b| b.name == "subtract" && b.block_type == "function"));
    }

    #[test]
    fn test_parse_async_function() {
        let source = r#"
async def fetch_data():
    return await get_data()
"#;
        let blocks = parse_module_internal(source).unwrap();

        assert!(blocks.len() >= 2);
        let async_func = blocks.iter().find(|b| b.name == "fetch_data").unwrap();
        assert_eq!(async_func.block_type, "async_function");
    }

    #[test]
    fn test_checksum_stability() {
        let source = "def foo(): pass";
        let checksum1 = calculate_checksum(source);
        let checksum2 = calculate_checksum(source);

        assert_eq!(checksum1, checksum2);
    }

    #[test]
    fn test_checksum_changes_with_content() {
        let source1 = "def foo(): pass";
        let source2 = "def foo(): return 1";

        let checksum1 = calculate_checksum(source1);
        let checksum2 = calculate_checksum(source2);

        assert_ne!(checksum1, checksum2);
    }

    #[test]
    fn test_parse_nested_functions() {
        let source = r#"
def outer():
    def inner():
        pass
    return inner
"#;
        let blocks = parse_module_internal(source).unwrap();

        // Should have: module + outer + inner
        assert!(blocks.len() >= 3);
        assert!(blocks.iter().any(|b| b.name == "outer"));
        assert!(blocks.iter().any(|b| b.name == "inner"));
    }

    #[test]
    fn test_multiline_signature_with_comment_colon() {
        // A multi-line signature where an intermediate line has a trailing
        // comment ending in `:` should NOT cause premature termination.
        let source = r#"
def foo(
    a,  # see also dict:
    b,
):
    pass
"#;
        let blocks = parse_module_internal(source).unwrap();

        let func = blocks.iter().find(|b| b.name == "foo").unwrap();
        assert_eq!(func.block_type, "function");
        assert_eq!(func.start_line, 2);
        assert_eq!(func.end_line, 6);
    }

    #[test]
    fn test_body_edits_preserve_the_module_signature() {
        for source in [
            "def foo(): return 17",
            "def foo(\n    a,  # note: (\n    b,\n):\n    return 17",
            "def foo(x='(:#'):  # note:\n    return 17",
            "async def foo(x='🙂'):\n    return 17",
        ] {
            let old = parse_module_internal(source).unwrap();
            let new = parse_module_internal(&source.replace("17", "18")).unwrap();
            assert_eq!(old[0].checksum, new[0].checksum);
            assert_ne!(old[1].checksum, new[1].checksum);
        }
    }

    #[test]
    fn test_body_start_line_simple_function() {
        let source = "def foo():\n    return 1\n";
        let blocks = parse_module_internal(source).unwrap();
        let func = blocks.iter().find(|b| b.name == "foo").unwrap();
        // def on line 1, body (return) on line 2
        assert_eq!(func.start_line, 1);
        assert_eq!(func.body_start_line, 2);
    }

    #[test]
    fn test_body_start_line_decorated_function() {
        let source = "@app.route('/api')\ndef get_data():\n    return []\n";
        let blocks = parse_module_internal(source).unwrap();
        let func = blocks.iter().find(|b| b.name == "get_data").unwrap();
        // start_line includes the decorator
        assert_eq!(func.start_line, 1);
        // Body starts at line 3 (the `return []` statement)
        assert_eq!(func.body_start_line, 3);
    }

    #[test]
    fn test_body_start_line_multi_decorator_function() {
        let source = "@login_required\n@app.route('/api')\ndef get_data():\n    return []\n";
        let blocks = parse_module_internal(source).unwrap();
        let func = blocks.iter().find(|b| b.name == "get_data").unwrap();
        // start_line is the first decorator
        assert_eq!(func.start_line, 1);
        assert_eq!(func.body_start_line, 4);
    }

    #[test]
    fn test_body_start_line_multiline_signature() {
        let source = "@app.route('/api')\ndef get_data(\n    param1: str,\n    param2: int,\n) -> list:\n    return []\n";
        let blocks = parse_module_internal(source).unwrap();
        let func = blocks.iter().find(|b| b.name == "get_data").unwrap();
        assert_eq!(func.start_line, 1);
        // Body is `return []` on line 6, not the closing `)` on line 5
        assert_eq!(func.body_start_line, 6);
    }

    #[test]
    fn test_body_start_line_async_function() {
        let source = "async def fetch():\n    return await get()\n";
        let blocks = parse_module_internal(source).unwrap();
        let func = blocks.iter().find(|b| b.name == "fetch").unwrap();
        assert_eq!(func.start_line, 1);
        assert_eq!(func.body_start_line, 2);
    }

    #[test]
    fn test_body_start_line_class_no_decorator() {
        let source = "class Foo:\n    x = 1\n";
        let blocks = parse_module_internal(source).unwrap();
        let cls = blocks.iter().find(|b| b.name == "Foo").unwrap();
        // Without decorators, start_line == body_start_line == class def line
        assert_eq!(cls.start_line, 1);
        assert_eq!(cls.body_start_line, 1);
    }

    #[test]
    fn test_body_start_line_decorated_class() {
        let source = "@dataclass\nclass Foo:\n    x: int = 1\n";
        let blocks = parse_module_internal(source).unwrap();
        let cls = blocks.iter().find(|b| b.name == "Foo").unwrap();
        // start_line includes the decorator
        assert_eq!(cls.start_line, 1);
        // body_start_line is the class def line (class body runs at import time)
        assert_eq!(cls.body_start_line, 2);
    }

    #[test]
    fn test_body_start_line_class_method() {
        let source = "class Foo:\n    def method(self):\n        return 1\n";
        let blocks = parse_module_internal(source).unwrap();
        let method = blocks.iter().find(|b| b.name == "method").unwrap();
        // method def on line 2, body on line 3
        assert_eq!(method.start_line, 2);
        assert_eq!(method.body_start_line, 3);
    }

    #[test]
    fn test_body_start_line_module() {
        let source = "x = 1\n";
        let blocks = parse_module_internal(source).unwrap();
        let module = blocks.iter().find(|b| b.name == "<module>").unwrap();
        assert_eq!(module.body_start_line, 1);
    }

    #[test]
    fn test_body_start_line_with_docstring() {
        // Docstring is an Expr statement in the AST — body_start_line will
        // point to it. That's fine: coverage.py doesn't mark bare string
        // literals as executed, so it won't cause false positives.
        let source = "def foo():\n    \"\"\"Docstring.\"\"\"\n    return 1\n";
        let blocks = parse_module_internal(source).unwrap();
        let func = blocks.iter().find(|b| b.name == "foo").unwrap();
        assert_eq!(func.start_line, 1);
        // body_start_line points to the docstring (first AST statement)
        assert_eq!(func.body_start_line, 2);
    }

    #[test]
    fn test_body_start_line_with_comment() {
        // Comments are not AST nodes — they're invisible to the parser.
        // body_start_line points to the first real statement after the comment.
        let source = "def foo():\n    # comment\n    return 1\n";
        let blocks = parse_module_internal(source).unwrap();
        let func = blocks.iter().find(|b| b.name == "foo").unwrap();
        assert_eq!(func.start_line, 1);
        // comment on line 2 is invisible to AST, body starts at line 3
        assert_eq!(func.body_start_line, 3);
    }

    #[test]
    fn test_parse_invalid_syntax() {
        let source = "def foo(";
        let result = parse_module_internal(source);

        assert!(result.is_err());
    }
}
