// Copyright (c) Solace Corporation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The crate does not depend on a storage engine, so its cases can't build one.

use std::{collections::BTreeSet, process::Command};

use proc_macro2::{Spacing, TokenStream, TokenTree};
use syn::Item;

/// The crate that `nisshi-broker` always depends on: a stub engine that does not store records. It
/// can't stand in for the caller's engine, so the crate may depend on it.
const STUB_ENGINE: &str = "nisshi-storage-null";

/// The source of the crate's macros.
const MACROS: &str = include_str!("../../src/lib.rs");

/// The crate that a caller adds as a dev-dependency itself, as the README says, because each
/// generated test is a `#[tokio::test]`.
const CALLER_DEPENDENCY: &str = "tokio";

/// Returns the name of each crate that the crate depends on: its normal dependencies, on every
/// target, with every feature of the crate on.
///
/// The test asks `cargo tree` instead of reading `Cargo.toml`, because a manifest can name an
/// engine in many forms: a table, a renamed package, a target section, or a crate that depends
/// on an engine itself.
fn resolved_dependencies() -> Vec<String> {
    let output = Command::new(env!("CARGO"))
        .args([
            "tree",
            "--package",
            env!("CARGO_PKG_NAME"),
            "--edges",
            "normal",
            "--all-features",
            "--target",
            "all",
            "--prefix",
            "none",
            "--format",
            "{p}",
            "--manifest-path",
        ])
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml"))
        .output()
        .expect("cargo tree runs");
    assert!(
        output.status.success(),
        "cargo tree failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    String::from_utf8(output.stdout)
        .expect("cargo tree prints UTF-8")
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .map(str::to_owned)
        .collect()
}

/// The crate does not depend on an engine crate, directly or through another crate, and does not
/// turn on a feature of `nisshi-broker` that builds an engine.
#[test]
fn dependencies_include_no_engine() {
    let dependencies = resolved_dependencies();
    assert!(
        dependencies.iter().any(|name| name == "nisshi-broker"),
        "cargo tree lists nisshi-broker, so the test reads the right package: {dependencies:?}"
    );

    let mut engines: Vec<&str> = dependencies
        .iter()
        .map(String::as_str)
        .filter(|name| name.starts_with("nisshi-storage-"))
        .filter(|name| *name != STUB_ENGINE && *name != env!("CARGO_PKG_NAME"))
        .collect();
    engines.sort_unstable();
    engines.dedup();
    assert!(
        engines.is_empty(),
        "nisshi-storage-integration-test must not depend on a storage engine, also through \
         another crate or a feature of nisshi-broker: {engines:?}"
    );
}

/// The macros' expansion reaches a dependency of the crate only through `$crate`, so it compiles in
/// a caller that has only the crate and `tokio`.
///
/// A test of this package, such as `outside_caller`, can't show this, because every dependency of
/// the crate is in scope for it.
#[test]
fn macro_expansion_names_no_dependency_of_the_crate() -> syn::Result<()> {
    let dependencies: BTreeSet<String> = resolved_dependencies()
        .into_iter()
        .filter(|name| name != env!("CARGO_PKG_NAME") && name != CALLER_DEPENDENCY)
        .map(|name| name.replace('-', "_"))
        .collect();

    let mut named = BTreeSet::new();
    for item in syn::parse_file(MACROS)?.items {
        if let Item::Macro(item) = item
            && item.mac.path.is_ident("macro_rules")
        {
            path_roots(item.mac.tokens, &mut named);
        }
    }
    named.retain(|root| dependencies.contains(root));

    assert!(
        named.is_empty(),
        "a macro of nisshi-storage-integration-test names a dependency of the crate, which a \
         caller does not have; reach it through `$crate::__private` instead: {named:?}"
    );
    Ok(())
}

/// Adds to `roots` the first segment of each path in `tokens` that has more than one segment,
/// such as `uuid` in `::uuid::Uuid` or in `uuid::Uuid`.
fn path_roots(tokens: TokenStream, roots: &mut BTreeSet<String>) {
    let trees: Vec<TokenTree> = tokens.into_iter().collect();
    for (index, tree) in trees.iter().enumerate() {
        match tree {
            TokenTree::Group(group) => path_roots(group.stream(), roots),
            TokenTree::Ident(ident) if is_path_separator(&trees, index + 1) => {
                let continues = index >= 3
                    && is_path_separator(&trees, index - 2)
                    && continues_a_path(&trees[index - 3]);
                if !continues {
                    _ = roots.insert(ident.to_string());
                }
            }
            _ => {}
        }
    }
}

/// Returns whether `trees` holds `::` at `index`.
fn is_path_separator(trees: &[TokenTree], index: usize) -> bool {
    matches!(
        (trees.get(index), trees.get(index + 1)),
        (Some(TokenTree::Punct(first)), Some(TokenTree::Punct(second)))
            if first.as_char() == ':' && first.spacing() == Spacing::Joint && second.as_char() == ':'
    )
}

/// Returns whether a `::` after `tree` continues a path, as after `$crate` or `Vec<u8>`, instead
/// of starting one.
fn continues_a_path(tree: &TokenTree) -> bool {
    match tree {
        TokenTree::Ident(_) => true,
        TokenTree::Punct(punct) => punct.as_char() == '>',
        _ => false,
    }
}
