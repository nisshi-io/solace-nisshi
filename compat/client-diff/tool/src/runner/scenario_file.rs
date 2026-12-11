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

use crate::drivers::Mix;

/// What `client-diff run` reads from a scenario: its actors and its `#!` directives.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ScenarioFile {
    producers: Vec<String>,
    /// The consumers, in the order of the scenario.
    pub(crate) consumers: Vec<String>,
    /// Whether a `#! mixed` line runs the scenario's mixed runs.
    pub(crate) mixed: bool,
    lines: Vec<String>,
}

/// The actors of one run: those that the Java driver plays, and those of the run's other
/// driver.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Actors {
    pub(crate) java: Vec<String>,
    pub(crate) other: Vec<String>,
}

impl ScenarioFile {
    pub(crate) fn parse(text: &str) -> Self {
        let mut scenario = Self::default();
        for line in text.lines() {
            let mut words = line.split_whitespace();
            match (words.next(), words.next()) {
                (Some("producer"), Some(actor)) => scenario.producers.push(actor.to_owned()),
                (Some("consumer"), Some(actor)) => scenario.consumers.push(actor.to_owned()),
                _ => {}
            }
            if line.starts_with("#! mixed") {
                scenario.mixed = true;
            }
            scenario.lines.push(line.to_owned());
        }
        scenario
    }

    /// Returns the `SECTION: ROW` of each `#! skip TARGET | SECTION: ROW` line for `target`,
    /// joined by newlines, or none when no line skips the scenario on `target`.
    pub(crate) fn skip(&self, target: &str) -> Option<String> {
        self.citations(&format!("#! skip {target} | "))
    }

    /// Returns the `SECTION: ROW` of each `#! skip-run RUN | SECTION: ROW` line for `run`, or
    /// none when no line skips the run.
    pub(crate) fn skip_run(&self, run: &str) -> Option<String> {
        self.citations(&format!("#! skip-run {run} | "))
    }

    fn citations(&self, start: &str) -> Option<String> {
        let citations: Vec<&str> = self
            .lines
            .iter()
            .filter_map(|line| line.strip_prefix(start))
            .collect();
        (!citations.is_empty()).then(|| citations.join("\n"))
    }

    /// Returns the actors of a run whose consumers belong to a driver other than Java's, with
    /// `mix`, or of the Java run when `java_run` is true. The producers are always Java's.
    pub(crate) fn actors(&self, java_run: bool, mix: Option<Mix>) -> Actors {
        let mut actors = Actors {
            java: self.producers.clone(),
            other: Vec::new(),
        };
        for (index, consumer) in self.consumers.iter().enumerate() {
            let is_java = java_run
                || match mix {
                    Some(Mix::JavaLeads) => index % 2 == 0,
                    Some(Mix::OtherLeads) => index % 2 == 1,
                    None => false,
                };
            if is_java {
                actors.java.push(consumer.clone());
            } else {
                actors.other.push(consumer.clone());
            }
        }
        actors
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SCENARIO: &str = "\
#! mixed
#! skip nisshi | Broker: a row
#! skip-run librdkafka | librdkafka: another row
producer p
consumer m1 group.id=g
consumer m2 group.id=g
consumer m3 group.id=g
m1 subscribe t
";

    #[test]
    fn parse_reads_actors_and_directives() {
        let scenario = ScenarioFile::parse(SCENARIO);
        assert_eq!(scenario.consumers, ["m1", "m2", "m3"]);
        assert!(scenario.mixed);
        assert_eq!(scenario.skip("nisshi").as_deref(), Some("Broker: a row"));
        assert_eq!(scenario.skip("kafka"), None);
        assert_eq!(
            scenario.skip_run("librdkafka").as_deref(),
            Some("librdkafka: another row")
        );
        assert_eq!(scenario.skip_run("rust"), None);
    }

    fn actors(java: &[&str], other: &[&str]) -> Actors {
        Actors {
            java: java.iter().map(|actor| (*actor).to_owned()).collect(),
            other: other.iter().map(|actor| (*actor).to_owned()).collect(),
        }
    }

    #[test]
    fn actors_split_consumers_by_the_mix() {
        let scenario = ScenarioFile::parse(SCENARIO);
        assert_eq!(
            scenario.actors(true, None),
            actors(&["p", "m1", "m2", "m3"], &[])
        );
        assert_eq!(
            scenario.actors(false, None),
            actors(&["p"], &["m1", "m2", "m3"])
        );
        assert_eq!(
            scenario.actors(false, Some(Mix::JavaLeads)),
            actors(&["p", "m1", "m3"], &["m2"])
        );
        assert_eq!(
            scenario.actors(false, Some(Mix::OtherLeads)),
            actors(&["p", "m2"], &["m1", "m3"])
        );
    }
}
