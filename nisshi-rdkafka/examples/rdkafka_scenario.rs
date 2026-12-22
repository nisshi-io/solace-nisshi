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

//! The client-diff scenario driver built against this crate. The driver's source names the
//! crate `rdkafka`, and also builds against rust-rdkafka with librdkafka, so that the trace
//! diff compares the two under the same application code.

extern crate nisshi_rdkafka as rdkafka;

use std::process::ExitCode;

/// The items of the scenario context's `ClientContext` impl that only rust-rdkafka has: none
/// here, because this crate reports no statistics.
macro_rules! librdkafka_client_context {
    () => {};
}

#[path = "../../compat/client-diff/driver-rdkafka/src/scenario.rs"]
mod scenario;

fn main() -> ExitCode {
    scenario::main(scenario::Library::NisshiRdkafka)
}
