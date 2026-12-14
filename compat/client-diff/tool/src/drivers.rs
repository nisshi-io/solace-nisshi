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

use std::{collections::BTreeMap, fmt, path::Path};

use serde::{
    Deserialize, Deserializer,
    de::{Error as _, IgnoredAny, MapAccess, Visitor},
};

use crate::{
    Error, files,
    runner::{DriverImage, Preparation},
};

/// The name of the Java driver, whose runs are the baseline of every other driver's runs.
pub(crate) const JAVA_DRIVER: &str = "java";

/// The drivers and the runs of `drivers.json`. README.md describes each trait of a driver.
#[derive(Debug, Deserialize)]
pub struct Drivers {
    drivers: BTreeMap<String, Driver>,
    runs: BTreeMap<String, RunDefinition>,
    /// The names of the runs, in the order of the file, which is the order in which
    /// `client-diff run` runs them.
    #[serde(skip)]
    run_order: Vec<String>,
}

/// The keys of the `drivers` and `runs` objects of `drivers.json`, in the order of the file.
///
/// serde keeps the last of two equal keys of a map, so reading the keys in order is how
/// [`Drivers::read`] finds a driver or a run that the file names twice.
#[derive(Deserialize)]
struct KeyOrder {
    #[serde(rename = "drivers")]
    _drivers: OrderedKeys,
    runs: OrderedKeys,
}

struct OrderedKeys(Vec<String>);

impl<'de> Deserialize<'de> for OrderedKeys {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeysVisitor;

        impl<'de> Visitor<'de> for KeysVisitor {
            type Value = OrderedKeys;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<OrderedKeys, A::Error> {
                let mut keys: Vec<String> = Vec::new();
                while let Some((key, IgnoredAny)) = map.next_entry::<String, IgnoredAny>()? {
                    if keys.contains(&key) {
                        return Err(A::Error::custom(format!("{key} is named twice")));
                    }
                    keys.push(key);
                }
                Ok(OrderedKeys(keys))
            }
        }

        deserializer.deserialize_map(KeysVisitor)
    }
}

/// The traits of one client's driver that decide how the comparison reads its runs.
#[derive(Clone, Debug, Deserialize)]
#[allow(clippy::struct_excessive_bools)]
pub(crate) struct Driver {
    /// Where the driver runs.
    pub(crate) place: Place,
    /// The image that runs a driver in a container, or none for the Java driver, whose image
    /// `client-diff run` knows, and for a driver on this machine.
    #[serde(default)]
    pub(crate) image: Option<DriverImage>,
    /// How `client-diff run` makes a driver in a container ready to run in its image, or none
    /// for a driver that needs nothing.
    #[serde(default)]
    pub(crate) prepare: Option<Preparation>,
    /// The folder of the driver's source, relative to the workspace, which its preparation
    /// reads.
    #[serde(default)]
    pub(crate) source: Option<String>,
    /// The driver's binary, relative to the workspace, or none for the Java driver, which
    /// `client-diff run` compiles.
    pub(crate) binary: Option<String>,
    /// The start of the key of each difference between a run of this driver and the Java
    /// run, or none for the Java driver, whose runs are the baseline.
    pub(crate) key_prefix: Option<String>,
    pub(crate) ordered_requests: bool,
    pub(crate) ordered_events: bool,
    pub(crate) own_assignors: bool,
    pub(crate) broker_traced: bool,
}

/// Where a driver runs: in a container, or on this machine.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Place {
    Container,
    Host,
}

/// One run of a scenario: the driver of its consumers, and how it mixes them with Java
/// consumers in one group, or none.
#[derive(Debug, Deserialize)]
pub(crate) struct RunDefinition {
    pub(crate) driver: String,
    pub(crate) mixed: Option<Mix>,
}

/// How a mixed run shares a group between Java consumers and the consumers of its driver.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Mix {
    /// The scenario's first consumer, which leads the group, and every other one after it
    /// are Java consumers.
    JavaLeads,
    /// The scenario's second consumer, and every other one after it, are Java consumers.
    OtherLeads,
}

impl Mix {
    /// Returns whether the scenario's consumer at `index`, counted from 0 in the order of the
    /// scenario, is a Java consumer in a run with this mix.
    pub(crate) fn is_java(self, index: usize) -> bool {
        match self {
            Self::JavaLeads => index.is_multiple_of(2),
            Self::OtherLeads => !index.is_multiple_of(2),
        }
    }
}

impl RunDefinition {
    pub(crate) fn is_mixed(&self) -> bool {
        self.mixed.is_some()
    }

    /// Returns the drivers that every run of this definition runs: its driver, and Java's in
    /// a mixed run. A run that is not mixed may run Java's driver too, for a scenario's
    /// consumers that only Java's driver plays.
    pub(crate) fn drivers(&self) -> Vec<&str> {
        let mut drivers = vec![self.driver.as_str()];
        if self.is_mixed() && self.driver != "java" {
            drivers.push("java");
        }
        drivers
    }
}

impl Drivers {
    /// Reads `drivers.json`.
    ///
    /// Returns [`Error::Json`] when the file names a driver or a run twice, and
    /// [`Error::Format`] when a run names a driver that the file lacks, or when a driver other
    /// than Java's has no `key_prefix`.
    pub fn read(path: &Path) -> Result<Self, Error> {
        let text = files::read_text(path)?;
        let parsed = serde_json::from_str::<Self>(&text).and_then(|drivers| {
            let order = serde_json::from_str::<KeyOrder>(&text)?;
            Ok(Self {
                run_order: order.runs.0,
                ..drivers
            })
        });
        let drivers = parsed.map_err(|source| Error::Json {
            path: path.to_owned(),
            source,
        })?;
        for (name, driver) in &drivers.drivers {
            // The comparison of a run with the Java run starts each key with the run's key
            // prefix, and the Java driver's runs are the ones that the others are compared with.
            let has_prefix = driver.key_prefix.is_some();
            if name != JAVA_DRIVER && !has_prefix {
                return Err(Error::Format(format!(
                    "{}: the driver {name} has no key_prefix",
                    path.display()
                )));
            }
            if name == JAVA_DRIVER && has_prefix {
                return Err(Error::Format(format!(
                    "{}: the driver {name} has a key_prefix, which only the drivers compared with it have",
                    path.display()
                )));
            }
        }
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

    /// Returns the names of the runs, in the order of `drivers.json`.
    pub(crate) fn run_names(&self) -> &[String] {
        &self.run_order
    }

    /// Returns the driver `name`.
    pub(crate) fn driver(&self, name: &str) -> Result<&Driver, Error> {
        self.drivers
            .get(name)
            .ok_or_else(|| Error::Format(format!("drivers.json does not name the driver {name}")))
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

#[cfg(test)]
mod tests {
    use std::{assert_matches, fs};

    use super::*;

    #[test]
    fn runs_keep_the_order_of_the_file() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("drivers.json");
        let driver = r#"{"place": "host", "binary": "x", "key_prefix": "", "ordered_requests": true,
            "ordered_events": true, "own_assignors": false, "broker_traced": false}"#;
        fs::write(
            &path,
            format!(
                r#"{{"drivers": {{"rust": {driver}}}, "runs": {{
                    "zeta": {{"driver": "rust", "mixed": null}},
                    "alpha": {{"driver": "rust", "mixed": "java-leads"}},
                    "mid": {{"driver": "rust", "mixed": "other-leads"}}}}}}"#
            ),
        )
        .unwrap();

        let drivers = Drivers::read(&path).unwrap();
        assert_eq!(drivers.run_names(), ["zeta", "alpha", "mid"]);
        let (alpha, driver) = drivers.run("alpha").unwrap();
        assert_eq!(alpha.mixed, Some(Mix::JavaLeads));
        assert_eq!(driver.place, Place::Host);
    }

    #[test]
    fn a_container_driver_names_its_image() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("drivers.json");
        fs::write(
            &path,
            r#"{"drivers": {"confluent": {"place": "container", "image": "python",
                "binary": "x.py", "key_prefix": "confluent:", "ordered_requests": false,
                "ordered_events": false, "own_assignors": true, "broker_traced": true}},
                "runs": {"confluent": {"driver": "confluent", "mixed": null}}}"#,
        )
        .unwrap();
        let drivers = Drivers::read(&path).unwrap();
        assert_eq!(
            drivers.driver("confluent").unwrap().image,
            Some(DriverImage::Python)
        );
    }

    #[test]
    fn each_driver_of_the_scenarios_names_what_its_container_needs() {
        // The crate's folder is `compat/client-diff/tool`, beside `drivers.json`.
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../drivers.json");
        let drivers = Drivers::read(&path).unwrap();
        for name in drivers.run_names() {
            let (_, driver) = drivers.run(name).unwrap();
            // The Java driver has no binary, and its image is the runner's own.
            if driver.place == Place::Container && driver.binary.is_some() {
                assert!(driver.image.is_some(), "the run {name} names no image");
            }
            if driver.prepare.is_some() {
                assert!(
                    driver.image.is_some() && driver.source.is_some(),
                    "the run {name} prepares a driver without an image or a source"
                );
            }
        }
    }

    #[test]
    fn a_run_of_a_missing_driver_is_a_format_error() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("drivers.json");
        fs::write(
            &path,
            r#"{"drivers": {}, "runs": {"java": {"driver": "java", "mixed": null}}}"#,
        )
        .unwrap();
        assert_matches!(Drivers::read(&path), Err(Error::Format(_)));
    }

    /// Returns the result of reading a `drivers.json` with `drivers` and `runs` as the text of
    /// its two objects.
    fn read_drivers(drivers: &str, runs: &str) -> Result<Drivers, Error> {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("drivers.json");
        fs::write(
            &path,
            format!(r#"{{"drivers": {{{drivers}}}, "runs": {{{runs}}}}}"#),
        )
        .unwrap();
        Drivers::read(&path)
    }

    const JAVA: &str = r#""java": {"place": "container", "binary": null, "key_prefix": null,
        "ordered_requests": true, "ordered_events": true, "own_assignors": false,
        "broker_traced": true}"#;

    const RUST: &str = r#""rust": {"place": "host", "binary": "x", "key_prefix": "",
        "ordered_requests": true, "ordered_events": true, "own_assignors": false,
        "broker_traced": false}"#;

    #[test]
    fn a_driver_without_a_key_prefix_is_a_format_error() {
        assert_matches!(read_drivers(&format!("{JAVA}, {RUST}"), ""), Ok(_));
        let without_prefix = RUST.replace(r#""key_prefix": "","#, "");
        assert_matches!(
            read_drivers(&format!("{JAVA}, {without_prefix}"), ""),
            Err(Error::Format(message)) if message.ends_with("the driver rust has no key_prefix")
        );
    }

    #[test]
    fn a_java_driver_with_a_key_prefix_is_a_format_error() {
        let with_prefix = JAVA.replace(r#""key_prefix": null"#, r#""key_prefix": "java:""#);
        assert_matches!(
            read_drivers(&format!("{with_prefix}, {RUST}"), ""),
            Err(Error::Format(message)) if message.contains("the driver java has a key_prefix")
        );
    }

    #[test]
    fn a_run_named_twice_is_a_json_error() {
        let run = r#""rust": {"driver": "rust", "mixed": null}"#;
        assert_matches!(
            read_drivers(&format!("{JAVA}, {RUST}"), &format!("{run}, {run}")),
            Err(Error::Json { source, .. }) if source.to_string().starts_with("rust is named twice")
        );
    }

    #[test]
    fn a_driver_named_twice_is_a_json_error() {
        assert_matches!(
            read_drivers(&format!("{JAVA}, {RUST}, {RUST}"), ""),
            Err(Error::Json { source, .. }) if source.to_string().starts_with("rust is named twice")
        );
    }
}
