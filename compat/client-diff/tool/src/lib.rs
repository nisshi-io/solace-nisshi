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

//! Compares the runs of the client-diff scenarios in `compat/client-diff/`, and reports every
//! difference: between Kafka's Java consumer and each other client, and between a run against
//! Kafka and the same run against Nisshi. `compat/client-diff/README.md` describes the
//! scenarios, the runs and the keys of the differences.

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

mod consumer_protocol;
mod difference;
mod drivers;
mod error;
mod expected;
mod files;
mod glob;
mod group;
mod json;
mod outcome;
mod python;
mod record_id;
pub mod recorded;
mod recording;
mod report;
mod run;
pub mod runner;
mod scenario;
mod sequence;
mod trace;

pub use drivers::Drivers;
pub use error::Error;
pub use report::{Report, ReportOptions};
