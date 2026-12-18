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

use std::assert_matches;

use serde_json::{Value, json};

use crate::{
    Error,
    outcome::{event_label, numbered_errors},
};

fn error(step: &str, exception: &str) -> Value {
    json!({"event": "error", "step": step, "error": exception})
}

fn labels(events: Vec<Value>) -> Vec<Value> {
    numbered_errors(events)
        .unwrap()
        .iter()
        .map(|event| event_label(event).unwrap())
        .collect()
}

#[test]
fn an_error_label_names_its_step_and_exception() {
    assert_eq!(
        labels(vec![
            json!({"event": "commit", "mode": "sync", "error": "TimeoutException"}),
            error("enforce-rebalance", "Unsupported"),
        ]),
        [
            json!("commit"),
            json!("error:enforce-rebalance:Unsupported")
        ]
    );
}

#[test]
fn each_repeat_of_an_error_gets_its_number() {
    assert_eq!(
        labels(vec![
            error("seek", "IllegalStateException"),
            error("seek", "IllegalStateException"),
            error("poll", "IllegalStateException"),
            error("seek", "TimeoutException"),
            error("seek", "IllegalStateException"),
        ]),
        [
            json!("error:seek:IllegalStateException"),
            json!("error:seek:IllegalStateException:2"),
            json!("error:poll:IllegalStateException"),
            json!("error:seek:TimeoutException"),
            json!("error:seek:IllegalStateException:3"),
        ]
    );
}

#[test]
fn an_error_without_its_step_is_a_format_error() {
    assert_matches!(
        numbered_errors(vec![json!({"event": "error", "error": "Unsupported"})]),
        Err(Error::Format(_))
    );
}
