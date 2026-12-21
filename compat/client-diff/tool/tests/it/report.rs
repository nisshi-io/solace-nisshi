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

use std::{fs, path::PathBuf};

use nisshi_client_diff::{Report, ReportOptions};
use serde_json::{Value, json};
use tempfile::TempDir;

const DRIVERS: &str = r#"{
  "drivers": {
    "java": {"place": "container", "binary": null, "key_prefix": null, "ordered_requests": true,
             "ordered_events": true, "own_assignors": false, "broker_traced": true},
    "rust": {"place": "host", "binary": "x", "key_prefix": "", "ordered_requests": true,
             "ordered_events": true, "own_assignors": false, "broker_traced": false},
    "librdkafka": {"place": "container", "binary": "x", "key_prefix": "librdkafka:",
                   "ordered_requests": false, "ordered_events": false, "own_assignors": true,
                   "broker_traced": true}
  },
  "runs": {
    "java": {"driver": "java", "mixed": null},
    "rust": {"driver": "rust", "mixed": null},
    "librdkafka": {"driver": "librdkafka", "mixed": null}
  }
}"#;

const FINDINGS: &str = "# Findings\n\n## Consumer\n\n| Finding | Classification |\n| --- | --- |\n| The consumer does not ask for stable offsets | ... |\n";

/// Results folders of the targets `kafka` and `nisshi`, each with one scenario, `fetch-offsets`,
/// and the files that a comparison reads beside them.
struct Fixture {
    folder: TempDir,
}

impl Fixture {
    fn new() -> Self {
        let fixture = Self {
            folder: tempfile::tempdir().unwrap(),
        };
        fs::write(fixture.path("drivers.json"), DRIVERS).unwrap();
        fs::write(fixture.path("FINDINGS.md"), FINDINGS).unwrap();
        fs::write(fixture.path("expected-diffs.txt"), "").unwrap();
        for target in ["kafka", "nisshi"] {
            let scenario = fixture.path(&format!("{target}/fetch-offsets"));
            fs::create_dir_all(&scenario).unwrap();
            fs::write(
                scenario.join("scenario.txt"),
                "consumer m1 group.id=g\nm1 subscribe t\nm1 poll records=1\n",
            )
            .unwrap();
        }
        fixture
    }

    fn path(&self, name: &str) -> PathBuf {
        self.folder.path().join(name)
    }

    /// Writes the run `name`, whose member `m1` received offset 0 of `t-0` and sent one
    /// OffsetFetch request with `require_stable`, and whose driver exited with `status`.
    fn write_run(&self, name: &str, require_stable: bool, status: u8) {
        self.write_run_of("kafka", name, require_stable, status);
    }

    /// Writes the run `name` of `target`, as [`Fixture::write_run`] does.
    fn write_run_of(&self, target: &str, name: &str, require_stable: bool, status: u8) {
        self.write_run_in(target, "fetch-offsets", name, require_stable, status);
    }

    /// Writes the run `name` of `scenario` of `target`, as [`Fixture::write_run`] does, and the
    /// scenario's file if it has none.
    fn write_run_in(
        &self,
        target: &str,
        scenario: &str,
        name: &str,
        require_stable: bool,
        status: u8,
    ) {
        let scenario_file = self.path(&format!("{target}/{scenario}/scenario.txt"));
        if !scenario_file.exists() {
            fs::create_dir_all(scenario_file.parent().unwrap()).unwrap();
            _ = fs::copy(
                self.path("kafka/fetch-offsets/scenario.txt"),
                &scenario_file,
            )
            .unwrap();
        }
        let run = self.path(&format!("{target}/{scenario}/{name}"));
        fs::create_dir_all(&run).unwrap();
        fs::write(run.join("status"), format!("{name} {status}\n")).unwrap();
        // The drivers add a suffix to each topic and group name, which the comparison removes.
        fs::write(run.join("suffix"), format!("r{name}\n")).unwrap();
        fs::write(run.join("consumers"), "m1\n").unwrap();
        let events = [
            json!({"member": "m1", "event": "started"}),
            json!({"member": "m1", "event": "record", "partition": "t-0", "offset": 0}),
            json!({"member": "m1", "event": "poll", "until": "records=1", "met": true}),
            json!({"member": "m1", "event": "closed"}),
        ];
        fs::write(run.join("events.jsonl"), lines(&events)).unwrap();
        let recording = [
            json!({"format": 1, "recording": "0123456789abcdef"}),
            json!({
                "connection": 1, "direction": "request", "time_us": 10, "api_key": 9,
                "api_version": 9, "correlation_id": 3, "client_id": "m1",
                "body": {"OffsetFetchRequest": {
                    "group_id": format!("g-r{name}"),
                    "topics": [{"name": format!("t-r{name}"), "partition_indexes": [1, 0]}],
                    "require_stable": require_stable,
                    "tag_buffer": [[0]],
                }},
            }),
        ];
        fs::write(run.join("trace-host.jsonl"), lines(&recording)).unwrap();
        // The other proxy recorded nothing but its header.
        let other = json!({"format": 1, "recording": "fedcba9876543210"});
        fs::write(run.join("trace-java.jsonl"), lines(&[other])).unwrap();
    }

    /// Replaces the events that the actors of the run `name` printed.
    fn write_events(&self, name: &str, events: &[Value]) {
        let run = self.path(&format!("kafka/fetch-offsets/{name}"));
        fs::write(run.join("events.jsonl"), lines(events)).unwrap();
    }

    /// Adds `lines` to the recording of the run `name`.
    fn append_trace(&self, name: &str, lines_to_add: &[Value]) {
        let path = self.path(&format!("kafka/fetch-offsets/{name}/trace-host.jsonl"));
        let mut text = fs::read_to_string(&path).unwrap();
        text.push_str(&lines(lines_to_add));
        fs::write(path, text).unwrap();
    }

    /// Returns the key of each unexpected difference of a report on this fixture.
    fn unexpected_keys(&self) -> Vec<String> {
        self.report(false)
            .lines
            .iter()
            .filter_map(|line| line.strip_prefix("  UNEXPECTED "))
            .map(|line| line.lines().next().unwrap_or_default().to_owned())
            .collect()
    }

    fn report(&self, complete: bool) -> Report {
        Report::build(&ReportOptions {
            results: self.path("kafka"),
            expected: self.path("expected-diffs.txt"),
            findings: self.path("FINDINGS.md"),
            drivers: self.path("drivers.json"),
            baseline: None,
            complete,
        })
        .unwrap()
    }

    /// Returns the report on the `nisshi` results, compared with the `kafka` results when
    /// `with_kafka` is set.
    fn nisshi_report(&self, with_kafka: bool, complete: bool) -> Report {
        Report::build(&ReportOptions {
            results: self.path("nisshi"),
            expected: self.path("expected-diffs.txt"),
            findings: self.path("FINDINGS.md"),
            drivers: self.path("drivers.json"),
            baseline: with_kafka.then(|| self.path("kafka")),
            complete,
        })
        .unwrap()
    }
}

fn lines(values: &[Value]) -> String {
    values.iter().map(|value| format!("{value}\n")).collect()
}

#[test]
fn runs_that_send_and_see_the_same_pass() {
    let fixture = Fixture::new();
    fixture.write_run("java", true, 0);
    fixture.write_run("rust", true, 0);

    let report = fixture.report(true);
    assert!(report.passed, "{:#?}", report.lines);
    assert_eq!(
        report.lines.first().unwrap(),
        "== fetch-offsets: 0 differences"
    );
    assert_eq!(
        report.lines.last().unwrap(),
        "kafka: 0 unexpected differences, 0 other problems"
    );
}

#[test]
fn a_field_that_differs_fails_unless_a_line_expects_it() {
    let fixture = Fixture::new();
    fixture.write_run("java", true, 0);
    fixture.write_run("rust", false, 0);

    let report = fixture.report(true);
    assert!(!report.passed);
    // The key names the field, and the detail where each request went: the first 8
    // characters of the recording id, the connection and the correlation id.
    let difference = concat!(
        "  UNEXPECTED trace:m1:group:OffsetFetch.require_stable\n",
        "    java[0] (01234567 connection 1 correlation 3) vs rust[0] (01234567 connection 1 ",
        "correlation 3) at require_stable: true vs false",
    );
    assert!(
        report.lines.iter().any(|line| line == difference),
        "{:#?}",
        report.lines
    );

    fs::write(
        fixture.path("expected-diffs.txt"),
        "kafka fetch-* trace:*:group:OffsetFetch.require_stable | Consumer: The consumer does not ask for stable offsets\n",
    )
    .unwrap();
    let report = fixture.report(true);
    assert!(report.passed, "{:#?}", report.lines);
    assert!(report.lines.iter().any(|line| line.starts_with(
        "  expected   trace:m1:group:OffsetFetch.require_stable  [Consumer: The consumer does not ask for stable offsets]"
    )));
}

#[test]
fn a_line_that_matches_nothing_fails_a_complete_run() {
    let fixture = Fixture::new();
    fixture.write_run("java", true, 0);
    fixture.write_run("rust", true, 0);
    fs::write(
        fixture.path("expected-diffs.txt"),
        "kafka * trace:*:apis:only-java:Fetch | Consumer: The consumer does not ask for stable offsets\n",
    )
    .unwrap();

    let note = "expected-diffs.txt:1 matched no difference (* trace:*:apis:only-java:Fetch)";
    let report = fixture.report(false);
    assert!(report.passed);
    assert!(report.lines.contains(&format!("note: {note}")));

    let report = fixture.report(true);
    assert!(!report.passed);
    assert!(
        report.lines.contains(&note.to_owned()),
        "{:#?}",
        report.lines
    );
}

#[test]
fn a_failed_driver_is_never_expected() {
    let fixture = Fixture::new();
    fixture.write_run("java", true, 0);
    fixture.write_run("rust", true, 124);
    // A pattern that matches every key still does not accept a failed run.
    fs::write(
        fixture.path("expected-diffs.txt"),
        "* * * | Consumer: The consumer does not ask for stable offsets\n",
    )
    .unwrap();

    let report = fixture.report(false);
    assert!(!report.passed);
    let run = fixture.path("kafka/fetch-offsets/rust");
    assert!(
        report.lines.contains(&format!(
            "  UNEXPECTED run:rust:rust:failed\n    it timed out after RUN_SECONDS; see {}/rust.log",
            run.display()
        )),
        "{:#?}",
        report.lines
    );
}

#[test]
fn a_skip_that_cites_a_missing_row_is_a_problem() {
    let fixture = Fixture::new();
    let scenario = fixture.path("kafka/fetch-offsets");
    fs::write(scenario.join("skipped"), "Broker: no such row\n").unwrap();

    let report = fixture.report(false);
    assert!(!report.passed);
    assert_eq!(
        report.lines,
        [
            "== fetch-offsets: skipped: Broker: no such row",
            "fetch-offsets: the skip cites a row that is wrong: FINDINGS.md has no row that starts \"no such row\" in \"Broker\"",
            "kafka: 0 unexpected differences, 1 other problems",
        ]
    );
}

#[test]
fn a_poll_whose_condition_did_not_hold_is_never_expected() {
    let fixture = Fixture::new();
    fixture.write_run("java", true, 0);
    fixture.write_events(
        "java",
        &[json!({"member": "m1", "event": "poll", "until": "records=1", "met": false})],
    );
    fs::write(
        fixture.path("expected-diffs.txt"),
        "* * * | Consumer: The consumer does not ask for stable offsets\n",
    )
    .unwrap();

    assert_eq!(fixture.unexpected_keys(), ["run:java:m1:unmet"]);
}

#[test]
fn a_callback_outside_a_session_or_a_polling_step_is_never_expected() {
    let fixture = Fixture::new();
    // The run of a driver without `ordered_events`, whose callbacks the comparison checks
    // for where they ran.
    fixture.write_run("librdkafka", true, 0);
    fixture.write_events(
        "librdkafka",
        &[
            json!({"member": "m1", "event": "assigned", "partitions": ["t-0"]}),
            json!({"member": "m1", "event": "started"}),
            json!({"member": "m1", "event": "revoked", "partitions": ["t-0"], "during": "seek"}),
            json!({"member": "m1", "event": "assigned", "partitions": ["t-0"], "during": "poll"}),
            json!({"member": "m1", "event": "closed"}),
            json!({"member": "m1", "event": "commit", "mode": "on-revoke"}),
        ],
    );

    assert_eq!(
        fixture.unexpected_keys(),
        [
            "run:librdkafka:m1:callback-outside-session",
            "run:librdkafka:m1:callback-during-seek",
            "run:librdkafka:m1:callback-outside-session",
        ]
    );
}

#[test]
fn a_group_that_does_not_consume_each_record_once_is_never_expected() {
    let fixture = Fixture::new();
    // Two consumers of one group make a group that the comparison checks.
    fs::write(
        fixture.path("kafka/fetch-offsets/scenario.txt"),
        "producer p\nconsumer m1 group.id=g\nconsumer m2 group.id=g\nm1 subscribe t\nm2 subscribe t\n",
    )
    .unwrap();
    fixture.write_run("java", true, 0);
    fixture.write_events(
        "java",
        &[
            json!({"member": "p", "event": "produced", "partition": "t-0", "offset": 0, "transaction": "none"}),
            json!({"member": "p", "event": "produced", "partition": "t-0", "offset": 1, "transaction": "none"}),
            // An aborted record that no consumer may read.
            json!({"member": "p", "event": "produced", "partition": "t-0", "offset": 2, "transaction": "abort"}),
            json!({"member": "m1", "event": "record", "partition": "t-0", "offset": 0}),
            json!({"member": "m2", "event": "record", "partition": "t-0", "offset": 0}),
            json!({"member": "m2", "event": "record", "partition": "t-0", "offset": 2}),
            json!({"member": "m1", "event": "assignment", "label": "both", "partitions": ["t-0"]}),
            json!({"member": "m2", "event": "assignment", "label": "both", "partitions": ["t-0", "t-1"]}),
        ],
    );
    fs::write(
        fixture.path("expected-diffs.txt"),
        "* * * | Consumer: The consumer does not ask for stable offsets\n",
    )
    .unwrap();

    let report = fixture.report(false);
    let details: Vec<&String> = report
        .lines
        .iter()
        .filter(|line| line.starts_with("  UNEXPECTED group:"))
        .collect();
    assert_eq!(
        details,
        [
            "  UNEXPECTED group:java:records\n    group g: not consumed [('t-0', 1)], consumed more than once [('t-0', 0)], never produced [('t-0', 2)]",
            "  UNEXPECTED group:java:assignment:both\n    not disjoint: {'m1': {'t-0'}, 'm2': {'t-0', 't-1'}}",
        ]
    );
}

#[test]
fn a_fetch_compares_only_the_partitions_that_returned_a_received_record() {
    let fixture = Fixture::new();
    fixture.write_run("java", true, 0);
    fixture.write_run("rust", true, 0);
    fixture.append_trace(
        "rust",
        &[
            json!({
                "connection": 2, "direction": "request", "time_us": 20, "api_key": 1,
                "api_version": 17, "correlation_id": 4, "client_id": "m1",
                "body": {"FetchRequest": {
                    "max_wait_ms": 500, "session_id": 0, "session_epoch": -1,
                    "topics": [{"topic": "t-rrust", "topic_id": "id", "partitions": [
                        {"partition": 0, "fetch_offset": 0, "tag_buffer": [[0]]},
                        {"partition": 1, "fetch_offset": 5, "tag_buffer": [[0]]},
                    ]}],
                    "forgotten_topics_data": [],
                    "tag_buffer": [[0]],
                }},
            }),
            // Partition 0 returns offset 0, which m1 received. Partition 1 returns offset 5,
            // which m1 never received.
            json!({
                "connection": 2, "direction": "response", "time_us": 30, "api_key": 1,
                "api_version": 17, "correlation_id": 4, "client_id": "m1",
                "body": {"FetchResponse": {"responses": [{"topic": "t-rrust", "topic_id": "id", "partitions": [
                    {"partition_index": 0, "records": {"batches": [{"base_offset": 0, "last_offset_delta": 0}]}},
                    {"partition_index": 1, "records": {"batches": [{"base_offset": 5, "last_offset_delta": 0}]}},
                ]}]}},
            }),
        ],
    );

    assert_eq!(
        fixture.unexpected_keys(),
        [
            "trace:m1:fetch:shape:only-rust:max_wait_ms=500,tagged_fields=",
            "trace:m1:fetch:partitions:only-rust:fetch_offset=0,partition=t-0",
            "trace:m1:apis:only-rust:Fetch",
        ]
    );
}

#[test]
fn a_nisshi_report_without_kafka_results_says_so_once() {
    let fixture = Fixture::new();
    fixture.write_run_of("nisshi", "java", true, 0);
    fixture.write_run_of("nisshi", "rust", true, 0);

    let report = fixture.nisshi_report(false, true);
    assert!(report.passed, "{:#?}", report.lines);
    assert_eq!(
        report.lines.first().unwrap(),
        "no Kafka baseline: no run is compared with a run against Kafka"
    );
    assert!(
        !report
            .lines
            .iter()
            .any(|line| line.starts_with("  no Kafka baseline for")),
        "{:#?}",
        report.lines
    );
    assert_eq!(
        report.lines.last().unwrap(),
        "nisshi: 0 unexpected differences, 0 other problems, no Kafka baseline"
    );
}

#[test]
fn a_kafka_run_whose_driver_failed_leaves_its_run_without_a_baseline() {
    let fixture = Fixture::new();
    fixture.write_run("java", true, 124);
    fixture.write_run("rust", true, 0);
    fixture.write_run_of("nisshi", "java", true, 0);
    fixture.write_run_of("nisshi", "rust", true, 0);

    let report = fixture.nisshi_report(true, true);
    let kafka_java = fixture.path("kafka/fetch-offsets/java");
    assert!(
        report.lines.contains(&format!(
            "  no Kafka baseline for java: the Kafka run failed (java), see {}",
            kafka_java.display()
        )),
        "{:#?}",
        report.lines
    );
    assert_eq!(
        report.lines.last().unwrap(),
        "nisshi: 0 unexpected differences, 0 other problems, 1 runs without a Kafka baseline"
    );
}

#[test]
fn a_kafka_run_that_finished_is_compared_even_when_its_runs_differ() {
    let fixture = Fixture::new();
    // The Kafka target's own comparison fails on this difference of its java and rust runs,
    // but both of its runs finished, so each is a baseline.
    fixture.write_run("java", true, 0);
    fixture.write_run("rust", false, 0);
    fixture.write_run_of("nisshi", "java", false, 0);
    fixture.write_run_of("nisshi", "rust", false, 0);

    let report = fixture.nisshi_report(true, false);
    assert!(
        report.lines.iter().any(|line| line
            .starts_with("  UNEXPECTED broker:java:trace:m1:group:OffsetFetch.require_stable")),
        "{:#?}",
        report.lines
    );
    assert_eq!(
        report.lines.last().unwrap(),
        "nisshi: 1 unexpected differences, 0 other problems, 0 runs without a Kafka baseline"
    );
}

#[test]
fn a_damaged_recording_of_a_failed_kafka_run_keeps_the_other_differences() {
    let fixture = Fixture::new();
    fixture.write_run("java", true, 124);
    fixture.write_run("rust", true, 0);
    // The failed driver's recording ends with a line that lacks its direction.
    let damaged = fixture.path("kafka/fetch-offsets/java/trace-host.jsonl");
    let mut text = fs::read_to_string(&damaged).unwrap();
    text.push_str(&lines(&[json!({"connection": 1, "time_us": 20})]));
    fs::write(damaged, text).unwrap();
    fixture.write_run_of("nisshi", "java", true, 0);
    fixture.write_run_of("nisshi", "rust", false, 0);

    let report = fixture.nisshi_report(true, false);
    assert!(
        report
            .lines
            .iter()
            .any(|line| line.starts_with("  UNEXPECTED trace:m1:group:OffsetFetch.require_stable")),
        "{:#?}",
        report.lines
    );
    assert!(
        report
            .lines
            .iter()
            .any(|line| line.starts_with("  no Kafka baseline for java: the Kafka run failed")),
        "{:#?}",
        report.lines
    );
    assert_eq!(
        report.lines.last().unwrap(),
        "nisshi: 1 unexpected differences, 0 other problems, 1 runs without a Kafka baseline"
    );
}

#[test]
fn a_complete_run_holds_a_broker_line_only_where_its_kafka_comparison_ran() {
    let fixture = Fixture::new();
    fixture.write_run("java", true, 124);
    fixture.write_run("rust", true, 0);
    fixture.write_run_of("nisshi", "java", true, 0);
    fixture.write_run_of("nisshi", "rust", true, 0);
    fs::write(
        fixture.path("expected-diffs.txt"),
        concat!(
            "nisshi fetch-* broker:java:trace:*:group:OffsetFetch.require_stable | Consumer: The consumer does not ask for stable offsets\n",
            "nisshi fetch-* trace:*:apis:only-java:Fetch | Consumer: The consumer does not ask for stable offsets\n",
        ),
    )
    .unwrap();

    // The Kafka java run failed, so the broker line is not stale, but the other line is.
    let report = fixture.nisshi_report(true, true);
    assert!(!report.passed);
    let problems: Vec<&String> = report
        .lines
        .iter()
        .filter(|line| line.starts_with("expected-diffs.txt:"))
        .collect();
    assert_eq!(
        problems,
        ["expected-diffs.txt:2 matched no difference (fetch-* trace:*:apis:only-java:Fetch)"],
        "{:#?}",
        report.lines
    );

    // Once the Kafka java run is compared, the broker line that matched nothing is stale.
    fixture.write_run("java", true, 0);
    let report = fixture.nisshi_report(true, true);
    assert!(
        report.lines.contains(
            &"expected-diffs.txt:1 matched no difference (fetch-* broker:java:trace:*:group:OffsetFetch.require_stable)"
                .to_owned()
        ),
        "{:#?}",
        report.lines
    );
}

#[test]
fn a_complete_run_holds_a_broker_line_by_the_scenarios_it_names() {
    let fixture = Fixture::new();
    fixture.write_run("java", true, 0);
    fixture.write_run_of("nisshi", "java", true, 0);
    // A second scenario whose java run has no Kafka run.
    fixture.write_run_in("nisshi", "other-offsets", "java", true, 0);
    fs::write(
        fixture.path("expected-diffs.txt"),
        concat!(
            "nisshi other-* broker:java:trace:*:group:OffsetFetch.require_stable | Consumer: The consumer does not ask for stable offsets\n",
            "nisshi no-such-scenario broker:java:trace:*:group:OffsetFetch.require_stable | Consumer: The consumer does not ask for stable offsets\n",
        ),
    )
    .unwrap();

    // fetch-offsets compared its java run with Kafka, but other-offsets did not, so the first
    // line is not stale; the second names no scenario, so it is.
    let report = fixture.nisshi_report(true, true);
    let problems: Vec<&String> = report
        .lines
        .iter()
        .filter(|line| line.starts_with("expected-diffs.txt:"))
        .collect();
    assert_eq!(
        problems,
        [
            "expected-diffs.txt:2 matched no difference (no-such-scenario broker:java:trace:*:group:OffsetFetch.require_stable)"
        ],
        "{:#?}",
        report.lines
    );
}

#[test]
fn group_records_differ_across_brokers() {
    let fixture = Fixture::new();
    for target in ["kafka", "nisshi"] {
        let scenario = fixture.path(&format!("{target}/fetch-offsets/scenario.txt"));
        let text = fs::read_to_string(&scenario).unwrap();
        fs::write(&scenario, format!("#! group-records\n{text}")).unwrap();
        fixture.write_run_of(target, "java", true, 0);
    }
    // m1 receives the same offset from Nisshi as from Kafka, with another value.
    fs::write(
        fixture.path("nisshi/fetch-offsets/java/events.jsonl"),
        lines(&[
            json!({"member": "m1", "event": "started"}),
            json!({"member": "m1", "event": "record", "partition": "t-0", "offset": 0,
                   "value": "changed"}),
            json!({"member": "m1", "event": "poll", "until": "records=1", "met": true}),
            json!({"member": "m1", "event": "closed"}),
        ]),
    )
    .unwrap();

    let keys: Vec<String> = fixture
        .nisshi_report(true, false)
        .lines
        .iter()
        .filter_map(|line| line.strip_prefix("  UNEXPECTED "))
        .map(|line| line.lines().next().unwrap_or_default().to_owned())
        .collect();
    assert_eq!(keys, ["broker:java:outcome:group:records:t-0"]);
}

#[test]
fn a_complete_run_matches_the_run_glob_of_a_broker_line_with_the_compared_runs() {
    let fixture = Fixture::new();
    fixture.write_run("java", true, 0);
    fixture.write_run_of("nisshi", "java", true, 0);
    fs::write(
        fixture.path("expected-diffs.txt"),
        concat!(
            "nisshi fetch-* broker:*:trace:*:group:OffsetFetch.require_stable | Consumer: The consumer does not ask for stable offsets\n",
            "nisshi fetch-* broker:lib*:trace:*:group:OffsetFetch.require_stable | Consumer: The consumer does not ask for stable offsets\n",
        ),
    )
    .unwrap();

    // `*` matches the java run, which was compared with Kafka, so the first line is stale;
    // `lib*` matches no compared run, so the second is not.
    let report = fixture.nisshi_report(true, true);
    let problems: Vec<&String> = report
        .lines
        .iter()
        .filter(|line| line.starts_with("expected-diffs.txt:"))
        .collect();
    assert_eq!(
        problems,
        [
            "expected-diffs.txt:1 matched no difference (fetch-* broker:*:trace:*:group:OffsetFetch.require_stable)"
        ],
        "{:#?}",
        report.lines
    );
}

#[test]
fn runs_without_a_java_run_to_compare_with_fail_and_make_no_line_stale() {
    let fixture = Fixture::new();
    fixture.write_run("rust", true, 0);
    fs::write(
        fixture.path("expected-diffs.txt"),
        "kafka * trace:*:apis:only-java:Fetch | Consumer: The consumer does not ask for stable offsets\n",
    )
    .unwrap();

    let report = fixture.report(true);
    assert!(!report.passed);
    assert!(
        report.lines.contains(
            &"no run was compared with the Java run: select `java` and another run".to_owned()
        ),
        "{:#?}",
        report.lines
    );
    assert!(
        !report
            .lines
            .iter()
            .any(|line| line.starts_with("expected-diffs.txt:")),
        "{:#?}",
        report.lines
    );
}

#[test]
fn a_run_without_the_exit_status_of_its_driver_is_a_problem() {
    let fixture = Fixture::new();
    fixture.write_run("java", true, 0);
    fixture.write_run("rust", true, 0);
    fs::remove_file(fixture.path("kafka/fetch-offsets/rust/status")).unwrap();

    let report = fixture.report(false);
    assert!(!report.passed);
    assert!(
        report
            .lines
            .iter()
            .any(|line| line.contains("/status lacks the exit status of rust")),
        "{:#?}",
        report.lines
    );
}
