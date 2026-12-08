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

//! The TLS and SASL options that every tool connecting to a broker shares.

#![allow(clippy::unwrap_used, clippy::expect_used)]
mod common;

pub mod certificate_chain;
pub mod error_messages;
pub mod passphrase;
pub mod private_key;

// Cargo only builds the modules declared above, so a file in `tests/it/` without a
// `pub mod` line would never compile or run. Fail instead of skipping it silently.
#[test]
fn every_test_file_is_declared() -> std::io::Result<()> {
    let declared = include_str!("main.rs");
    let mut undeclared = Vec::new();

    for entry in std::fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/it"))? {
        let path = entry?.path();
        let Some(stem) = path.file_stem().and_then(|stem| stem.to_str()) else {
            continue;
        };

        if path.extension().is_some_and(|extension| extension == "rs")
            && stem != "main"
            && !declared.contains(&format!("\npub mod {stem};\n"))
        {
            undeclared.push(stem.to_owned());
        }
    }

    assert!(
        undeclared.is_empty(),
        "add `pub mod <name>;` to tests/it/main.rs for: {undeclared:?}"
    );
    Ok(())
}
