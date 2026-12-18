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

use std::{fs, process::Command};

#[test]
fn run_help_hides_the_storage_engine() {
    // The test runs the binary, because setting a variable of this process needs `unsafe`.
    let output = Command::new(env!("CARGO_BIN_EXE_client-diff"))
        .args(["run", "--help"])
        .env("STORAGE_ENGINE", "postgres://u:sekret@db/n?password=sekret")
        .output()
        .unwrap();
    assert!(output.status.success());
    let help = String::from_utf8_lossy(&output.stdout);
    assert!(help.contains("STORAGE_ENGINE"), "{help}");
    assert!(!help.contains("sekret"), "{help}");
}

#[test]
fn diff_with_a_malformed_drivers_file_exits_with_2() {
    let folder = tempfile::tempdir().unwrap();
    let results = folder.path().join("kafka");
    fs::create_dir(&results).unwrap();
    fs::write(folder.path().join("drivers.json"), "{").unwrap();
    fs::write(folder.path().join("expected-diffs.txt"), "").unwrap();
    fs::write(folder.path().join("FINDINGS.md"), "").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_client-diff"))
        .arg("diff")
        .arg("--drivers")
        .arg(folder.path().join("drivers.json"))
        .arg(&results)
        .arg(folder.path().join("expected-diffs.txt"))
        .arg(folder.path().join("FINDINGS.md"))
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("drivers.json"), "{stderr}");
}
