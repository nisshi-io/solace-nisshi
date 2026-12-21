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

use std::{
    fmt::Debug,
    io::{self, Write as _},
    sync::{Mutex, PoisonError},
};

use serde_json::Value;

/// Where the actors' events go: one JSON object per event, with `member` and `event`.
pub trait Events: Debug + Send + Sync {
    fn emit(&self, event: Value);
}

/// Prints each event as a line on standard output, which the trace diff reads.
#[derive(Clone, Copy, Debug, Default)]
pub struct StdoutEvents;

impl Events for StdoutEvents {
    fn emit(&self, event: Value) {
        let mut stdout = io::stdout().lock();
        _ = writeln!(stdout, "{event}");
        _ = stdout.flush();
    }
}

/// Keeps each event in memory, in the order of the calls.
#[derive(Debug, Default)]
pub struct CollectedEvents {
    events: Mutex<Vec<Value>>,
}

impl CollectedEvents {
    /// Returns the events so far.
    pub fn events(&self) -> Vec<Value> {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Events for CollectedEvents {
    fn emit(&self, event: Value) {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(event);
    }
}
