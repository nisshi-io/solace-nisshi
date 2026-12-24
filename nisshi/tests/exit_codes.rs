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

//! The exit statuses of the client tools, against the `nisshi` binary: 0 success, 2 usage error,
//! 3 broker unreachable, 4 broker refused. docs/commands.md documents them.

#![cfg(feature = "dynostore")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{Broker, closed_port, run, schema_registry};
use std::thread;

const TOOLS: [&[&str]; 5] = [
    &["topic", "list"],
    &["cat", "consume", "taxi"],
    &["user", "delete", "alice"],
    &[
        "generator",
        "taxi",
        "--per-second",
        "1",
        "--duration-seconds",
        "1",
    ],
    &["perf", "taxi", "produce", "--duration", "1s"],
];

#[test]
fn success_is_0() {
    let broker = Broker::start();

    assert_eq!(Some(0), broker.run(&["topic", "list"], "").status.code());
}

#[test]
fn a_wrong_command_line_is_a_usage_error_for_every_tool() {
    for tool in ["topic", "cat", "user", "generator", "perf"] {
        let output = run(&[tool, "--no-such-option"]);

        assert_eq!(Some(2), output.status.code(), "{tool}: {output:?}");
    }

    let output = run(&["topic", "list", "--output", "yaml"]);
    assert_eq!(Some(2), output.status.code(), "{output:?}");

    let output = run(&["topic", "create", "taxi", "--tls-cert-file", "cert.pem"]);
    assert_eq!(Some(2), output.status.code(), "{output:?}");
}

#[test]
fn an_unusable_tls_or_sasl_option_is_a_usage_error() {
    let output = run(&["topic", "list", "--sasl-username", "alice"]);

    assert_eq!(Some(2), output.status.code(), "{output:?}");
}

#[test]
fn a_refusal_by_the_broker_is_4() {
    let broker = Broker::start();
    _ = broker.run(&["topic", "create", "taxi"], "");

    for args in [
        &["topic", "create", "taxi"][..],
        &["topic", "delete", "missing"][..],
        &["user", "delete", "alice"][..],
        &["cat", "consume", "missing"][..],
    ] {
        let output = broker.run(args, "");

        assert_eq!(Some(4), output.status.code(), "{args:?}: {output:?}");
    }

    let output = broker.run(
        &["cat", "produce", "taxi", "--partition", "7"],
        "{\"value\": 1}\n",
    );
    assert_eq!(Some(4), output.status.code(), "{output:?}");
}

/// Runs each tool against a port nobody listens on. A client retries a refused connection for 30
/// seconds before it gives up, so the tools run side by side.
#[test]
fn a_broker_that_is_not_there_is_3_for_every_client_tool() {
    every_tool_ends_with_3(&format!("tcp://127.0.0.1:{}", closed_port()), "unreachable");
}

/// Runs each tool against a host name that does not resolve. The top-level domain `.invalid` is
/// reserved so that no name under it ever resolves (RFC 2606), and a lookup that fails needs no
/// network.
#[test]
fn an_address_that_does_not_resolve_is_3_for_every_client_tool() {
    every_tool_ends_with_3("tcp://nisshi-no-such-host.invalid:9092", "unresolved");
}

/// Runs every client tool against the broker at `url`, side by side, and asserts that each ends
/// with 3. `name` keeps the schema registry directory of one test apart from another's.
fn every_tool_ends_with_3(url: &str, name: &str) {
    let url = url.to_owned();
    let (registry, schema_registry) = schema_registry(name);

    let runs = TOOLS.map(|args| {
        let mut args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
        // `perf` takes `--broker` before its subcommand, the others after theirs.
        if args[0] == "perf" {
            args.insert(1, url.clone());
            args.insert(1, "--broker".into());
        } else {
            args.extend(["--broker".into(), url.clone()]);
        }
        if args[0] == "generator" {
            args.extend(["--schema-registry".into(), schema_registry.clone()]);
        }
        thread::spawn(move || {
            let borrowed: Vec<&str> = args.iter().map(String::as_str).collect();
            (args.clone(), run(&borrowed))
        })
    });

    let results: Vec<_> = runs
        .into_iter()
        .map(|run| run.join().expect("run"))
        .collect();
    _ = std::fs::remove_dir_all(&registry);

    for (args, output) in results {
        assert_eq!(Some(3), output.status.code(), "{args:?}: {output:?}");
    }
}

/// `generator` and `perf` log in when their first request needs a connection, inside a producer
/// task, not when they start. A refused login must end the run with 4 then, not leave the
/// producers idle until the run ends, with 0.
#[test]
fn a_refused_login_ends_generator_and_perf_with_4() {
    // This broker has no SASL, so it refuses a login with `ILLEGAL_SASL_STATE`.
    let broker = Broker::start();
    let (registry, schema_registry) = schema_registry("login");
    let password = [("SASL_PASSWORD", "secret")];

    let perf = broker.run_unaided(
        &[
            "perf",
            "taxi",
            "--sasl-username",
            "alice",
            "--broker",
            broker.url(),
            "produce",
            "--duration",
            "30s",
        ],
        &password,
    );
    assert_eq!(Some(4), perf.status.code(), "perf: {perf:?}");
    assert!(
        String::from_utf8_lossy(&perf.stderr).contains("does not use SASL"),
        "perf: {perf:?}"
    );

    let generator = broker.run_unaided(
        &[
            "generator",
            "taxi",
            "--sasl-username",
            "alice",
            "--broker",
            broker.url(),
            "--schema-registry",
            &schema_registry,
            "--per-second",
            "1",
            "--duration-seconds",
            "30",
        ],
        &password,
    );
    _ = std::fs::remove_dir_all(&registry);
    assert_eq!(Some(4), generator.status.code(), "generator: {generator:?}");
    assert!(
        String::from_utf8_lossy(&generator.stderr).contains("does not use SASL"),
        "generator: {generator:?}"
    );
}

/// A refused produce request ends `generator` and `perf` at once, with 4, before the run's
/// duration ends.
#[test]
fn a_refused_produce_ends_generator_and_perf_with_4() {
    let broker = Broker::start();
    _ = broker.run(&["topic", "create", "taxi"], "");
    let (registry, schema_registry) = schema_registry("refused");

    // Partition 7 of a topic that has one partition: the broker answers with an error code.
    let started = std::time::Instant::now();
    let perf = broker.run_unaided(
        &[
            "perf",
            "taxi",
            "--broker",
            broker.url(),
            "produce",
            "--partition",
            "7",
            "--duration",
            "30s",
        ],
        &[],
    );
    assert_eq!(Some(4), perf.status.code(), "perf: {perf:?}");
    assert!(
        String::from_utf8_lossy(&perf.stderr).contains("UnknownTopicOrPartition"),
        "perf: {perf:?}"
    );
    // The text summary of a refused run is a line of zeros, so it says which line it is.
    assert!(
        String::from_utf8_lossy(&perf.stdout)
            .lines()
            .any(|line| line.starts_with("summary: ")),
        "perf: {perf:?}"
    );

    let generator = broker.run_unaided(
        &[
            "generator",
            "taxi",
            "--broker",
            broker.url(),
            "--schema-registry",
            &schema_registry,
            "--partition",
            "7",
            "--duration-seconds",
            "30",
        ],
        &[],
    );
    _ = std::fs::remove_dir_all(&registry);
    assert_eq!(Some(4), generator.status.code(), "generator: {generator:?}");
    assert!(
        String::from_utf8_lossy(&generator.stderr).contains("UnknownTopicOrPartition"),
        "generator: {generator:?}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(20),
        "a refusal ends the run before its duration: {:?}",
        started.elapsed()
    );
}

/// A run that produced everything it was asked to, and then could not export its metrics, ends
/// with 1: the run was asked for metrics with `--otlp-endpoint-url` and gave none.
#[test]
fn a_collector_that_is_down_when_a_successful_generator_run_ends_is_1() {
    let broker = Broker::start();
    _ = broker.run(&["topic", "create", "taxi"], "");
    let (registry, schema_registry) = schema_registry("collector-down");

    let output = broker.run(
        &[
            "generator",
            "taxi",
            "--schema-registry",
            &schema_registry,
            "--per-second",
            "1",
            "--duration-seconds",
            "1",
            "--otlp-endpoint-url",
            &format!("http://127.0.0.1:{}", closed_port()),
            "--output",
            "json",
        ],
        "",
    );
    _ = std::fs::remove_dir_all(&registry);

    assert_eq!(Some(1), output.status.code(), "{output:?}");
    // The export fails after the run, so the summary still prints.
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("\"type\":\"summary\""),
        "{output:?}"
    );
    // The 1 is the failed export's, and nothing else's.
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("were not exported"),
        "{output:?}"
    );
}

/// `nisshi broker` keeps the exit status of a server, 1 for any failure. A certificate that
/// can't be read is a usage error (2) for a client tool.
#[test]
fn a_broker_that_fails_to_start_exits_with_1() {
    let output = run(&[
        "broker",
        "--cert",
        "/no/such/cert.pem",
        "--key",
        "/no/such/key.pem",
    ]);

    assert_eq!(Some(1), output.status.code(), "{output:?}");
}

/// The user can fix the key file, so the message must not call the error unknown.
#[test]
fn a_malformed_encrypted_key_is_reported_without_an_unknown_error_prefix() {
    let directory = tempfile::tempdir().unwrap();
    let certified = rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap();
    let certificate = directory.path().join("cert.pem");
    std::fs::write(&certificate, certified.cert.pem()).unwrap();
    let key = directory.path().join("key.pem");
    std::fs::write(
        &key,
        "-----BEGIN ENCRYPTED PRIVATE KEY-----\nMIIBvTBX\n-----END ENCRYPTED PRIVATE KEY-----\n",
    )
    .unwrap();
    let passphrase = directory.path().join("passphrase");
    std::fs::write(&passphrase, "secret").unwrap();
    let [certificate, key, passphrase] =
        [&certificate, &key, &passphrase].map(|path| path.to_str().unwrap());

    let broker = run(&[
        "broker",
        "--cert",
        certificate,
        "--key",
        key,
        "--key-passphrase-file",
        passphrase,
    ]);
    let client = run(&[
        "topic",
        "list",
        "--tls-cert-file",
        certificate,
        "--tls-key-file",
        key,
        "--tls-key-passphrase-file",
        passphrase,
    ]);

    for (output, status, option) in [(broker, 1, "(--key)."), (client, 2, "(--tls-key-file).")] {
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert_eq!(Some(status), output.status.code(), "{output:?}");
        assert!(
            stderr.contains(&format!("error: TLS private key {key} could not be loaded")),
            "{stderr}"
        );
        assert!(stderr.contains(option), "{stderr}");
    }
}
