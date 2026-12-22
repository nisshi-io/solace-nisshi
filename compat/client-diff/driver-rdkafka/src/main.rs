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

//! The client-diff scenario driver built against rust-rdkafka with its bundled librdkafka.

use std::process::ExitCode;

/// The items of the scenario context's `ClientContext` impl that only rust-rdkafka has: the
/// statistics callback, which keeps each partition's fetch state for `poll positioned`.
macro_rules! librdkafka_client_context {
    () => {
        fn stats(&self, statistics: rdkafka::Statistics) {
            self.set_fetch_states(statistics.topics.into_iter().flat_map(|(topic, entry)| {
                entry.partitions.into_values().map(move |partition| {
                    ((topic.clone(), partition.partition), partition.fetch_state)
                })
            }));
        }
    };
}

mod scenario;

fn main() -> ExitCode {
    scenario::main(scenario::Library::Librdkafka)
}
