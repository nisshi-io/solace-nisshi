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

use std::{collections::BTreeMap, path::Path};

use serde::Deserialize;

use crate::{Error, files};

/// The drivers and the runs of `drivers.json`, which `run.sh` reads too. README.md describes
/// each trait of a driver.
#[derive(Debug, Deserialize)]
pub struct Drivers {
    drivers: BTreeMap<String, Driver>,
    runs: BTreeMap<String, RunDefinition>,
}

/// The traits of one client's driver that decide how the comparison reads its runs.
#[derive(Clone, Debug, Deserialize)]
#[allow(clippy::struct_excessive_bools)]
pub(crate) struct Driver {
    /// The start of the key of each difference between a run of this driver and the Java
    /// run, or none for the Java driver, whose runs are the baseline.
    pub(crate) key_prefix: Option<String>,
    pub(crate) ordered_requests: bool,
    pub(crate) ordered_events: bool,
    pub(crate) own_assignors: bool,
    pub(crate) broker_traced: bool,
}

/// One run of a scenario: the driver of its consumers, and how it mixes them with Java
/// consumers in one group, or none.
#[derive(Debug, Deserialize)]
pub(crate) struct RunDefinition {
    driver: String,
    mixed: Option<String>,
}

impl RunDefinition {
    pub(crate) fn is_mixed(&self) -> bool {
        self.mixed.as_deref().is_some_and(|mixed| !mixed.is_empty())
    }
}

impl Drivers {
    /// Reads `drivers.json`, and fails when a run names a driver that the file lacks.
    pub fn read(path: &Path) -> Result<Self, Error> {
        let drivers: Self =
            serde_json::from_str(&files::read_text(path)?).map_err(|source| Error::Json {
                path: path.to_owned(),
                source,
            })?;
        for (name, run) in &drivers.runs {
            if !drivers.drivers.contains_key(&run.driver) {
                return Err(Error::Format(format!(
                    "{}: the run {name} names the driver {}, which the file lacks",
                    path.display(),
                    run.driver
                )));
            }
        }
        Ok(drivers)
    }

    /// Returns the definition of the run `name`, and its driver.
    pub(crate) fn run(&self, name: &str) -> Result<(&RunDefinition, &Driver), Error> {
        let definition = self
            .runs
            .get(name)
            .ok_or_else(|| Error::Format(format!("drivers.json does not name the run {name}")))?;
        let driver = self.drivers.get(&definition.driver).ok_or_else(|| {
            Error::Format(format!(
                "drivers.json does not name the driver {}",
                definition.driver
            ))
        })?;
        Ok((definition, driver))
    }

    /// Returns whether `drivers.json` names the run `name`.
    pub(crate) fn has_run(&self, name: &str) -> bool {
        self.runs.contains_key(name)
    }

    /// Returns the run whose comparison makes a difference with `key`: the run that a
    /// `broker:RUN:` key names, the unmixed run whose driver's key prefix starts the key, or
    /// else `rust`, whose prefix is empty.
    pub(crate) fn run_of_key<'a>(&'a self, key: &'a str) -> &'a str {
        if let Some(rest) = key.strip_prefix("broker:") {
            return rest.split(':').next().unwrap_or(rest);
        }
        self.runs
            .iter()
            .find(|(_, run)| {
                !run.is_mixed()
                    && self
                        .drivers
                        .get(&run.driver)
                        .and_then(|driver| driver.key_prefix.as_deref())
                        .is_some_and(|prefix| !prefix.is_empty() && key.starts_with(prefix))
            })
            .map_or("rust", |(name, _)| name.as_str())
    }
}
