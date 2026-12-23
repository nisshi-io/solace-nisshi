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

//! The differences that `expected-diffs.txt` expects, and the rows of `FINDINGS.md` that each
//! one cites.

use std::{collections::HashMap, path::Path};

use crate::{Error, files, glob};

/// The starts of the keys of the differences that no line of `expected-diffs.txt` may accept:
/// a run that failed, a group that did not consume each record once or did not print the Java
/// run's assignments, and a mixed run whose member failed otherwise than in the run of its own
/// driver.
const NEVER_EXPECTED: [&str; 3] = ["run:", "mixed:", "group:"];

/// The first cell of each row of the tables of `FINDINGS.md` that have a `Classification`
/// column, other than a header row, under each `## ` heading, by the heading. The other tables
/// list the findings that Nisshi fixed, which no difference can stand for.
#[derive(Debug)]
pub(crate) struct Findings {
    sections: HashMap<String, Vec<String>>,
}

impl Findings {
    pub(crate) fn read(path: &Path) -> Result<Self, Error> {
        let text = files::read_text(path)?;
        let lines: Vec<&str> = text.lines().collect();
        let mut sections: HashMap<String, Vec<String>> = HashMap::new();
        let mut section = None;
        let mut classified = false;
        for (number, line) in lines.iter().enumerate() {
            if let Some(heading) = line.strip_prefix("## ") {
                let heading = heading.trim().to_owned();
                _ = sections.insert(heading.clone(), Vec::new());
                section = Some(heading);
                classified = false;
                continue;
            }
            let header = lines
                .get(number + 1)
                .is_some_and(|next| is_table_separator(next));
            if header {
                classified = line.split('|').any(|cell| cell.trim() == "Classification");
            }
            if let Some(section) = &section
                && classified
                && line.starts_with('|')
                && !header
                && !is_table_separator(line)
            {
                let cell = line.split('|').nth(1).unwrap_or_default().trim();
                sections
                    .entry(section.clone())
                    .or_default()
                    .push(cell.to_owned());
            }
        }
        Ok(Self { sections })
    }

    /// Returns why `citation`, written `SECTION: ROW`, names no row of `FINDINGS.md`, or none
    /// when the section holds the row's text.
    pub(crate) fn problem_with(&self, citation: &str) -> Option<String> {
        let citation = citation.trim();
        let (section, row) = citation.split_once(':').unwrap_or((citation, ""));
        let (section, row) = (section.trim(), row.trim());
        let found = !row.is_empty()
            && self
                .sections
                .get(section)
                .is_some_and(|cells| cells.iter().any(|cell| cell.starts_with(row)));
        (!found).then(|| format!("FINDINGS.md has no row that starts \"{row}\" in \"{section}\""))
    }
}

/// Returns whether `line` is the line under a table's header row, such as `| --- | :-: |`.
fn is_table_separator(line: &str) -> bool {
    line.starts_with('|') && line.chars().all(|c| matches!(c, '|' | '-' | ':' | ' '))
}

/// A line of `expected-diffs.txt`: `TARGET SCENARIO KEY | SECTION: ROW`, each of the first
/// three a shell pattern.
#[derive(Debug)]
pub(crate) struct ExpectedDifference {
    pub(crate) target: String,
    pub(crate) scenario: String,
    pub(crate) key: String,
    pub(crate) citation: String,
    /// The number of the line in the file, from 1.
    pub(crate) line: usize,
    /// Whether a difference of this comparison matched the line.
    pub(crate) used: bool,
}

impl ExpectedDifference {
    pub(crate) fn allows_key(key: &str) -> bool {
        !NEVER_EXPECTED.iter().any(|start| key.starts_with(start))
    }

    /// Reads `expected-diffs.txt`, and returns its lines and a problem for each line that is
    /// wrong. A line that cites a row that `findings` lacks still expects its difference.
    pub(crate) fn read_all(
        path: &Path,
        findings: &Findings,
    ) -> Result<(Vec<Self>, Vec<String>), Error> {
        let mut expected = Vec::new();
        let mut problems = Vec::new();
        for (index, line) in files::read_lines(path)?.iter().enumerate() {
            let number = index + 1;
            if line.trim().is_empty() || line.starts_with('#') {
                continue;
            }
            let (patterns, citation) = line.split_once('|').unwrap_or((line, ""));
            let fields: Vec<&str> = patterns.split_whitespace().collect();
            let [target, scenario, key] = fields[..] else {
                problems.push(format!(
                    "{}:{number}: needs TARGET SCENARIO KEY | SECTION: ROW",
                    path.display()
                ));
                continue;
            };
            if !citation.contains(':') {
                problems.push(format!(
                    "{}:{number}: needs TARGET SCENARIO KEY | SECTION: ROW",
                    path.display()
                ));
                continue;
            }
            if !Self::allows_key(key) {
                problems.push(format!(
                    "{}:{number}: a key that starts with ('run:', 'mixed:', 'group:') can't be expected",
                    path.display()
                ));
                continue;
            }
            if let Some(problem) = findings.problem_with(citation) {
                problems.push(format!("{}:{number}: {problem}", path.display()));
            }
            expected.push(Self {
                target: target.to_owned(),
                scenario: scenario.to_owned(),
                key: key.to_owned(),
                citation: citation.trim().to_owned(),
                line: number,
                used: false,
            });
        }
        Ok((expected, problems))
    }

    /// Returns whether the line matches a difference with `key` in `scenario` against `target`.
    pub(crate) fn matches(&self, target: &str, scenario: &str, key: &str) -> bool {
        glob::matches(target, &self.target)
            && glob::matches(scenario, &self.scenario)
            && glob::matches(key, &self.key)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    fn findings() -> Findings {
        Findings {
            sections: HashMap::from([(
                "Consumer".to_owned(),
                vec!["The consumer fetches without a fetch session".to_owned()],
            )]),
        }
    }

    #[test]
    fn a_citation_starts_the_first_cell_of_a_row_of_its_section() {
        let findings = findings();
        assert_eq!(
            findings.problem_with(" Consumer: The consumer fetches without a fetch session "),
            None
        );
        assert_eq!(
            findings.problem_with("Consumer: The consumer fetches"),
            None
        );
        assert_eq!(
            findings.problem_with("Consumer: fetches without"),
            Some(
                "FINDINGS.md has no row that starts \"fetches without\" in \"Consumer\"".to_owned()
            )
        );
        assert_eq!(
            findings.problem_with("Broker: The consumer fetches"),
            Some(
                "FINDINGS.md has no row that starts \"The consumer fetches\" in \"Broker\""
                    .to_owned()
            )
        );
        assert_eq!(
            findings.problem_with("Consumer:"),
            Some("FINDINGS.md has no row that starts \"\" in \"Consumer\"".to_owned())
        );
    }

    #[test]
    fn findings_sections_hold_the_first_cell_of_each_row_but_the_header() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("FINDINGS.md");
        fs::write(
            &path,
            concat!(
                "# Title\n| before | any heading |\n",
                "## Consumer \nChecked by the memory engine.\n\n",
                "| Finding | Classification |\n| --- | :-: |\n| row one | Looser |\n",
                "### Sub\n| row two | Missing |\n",
                "### Fixed\n| Finding | Was | Now |\n| --- | --- | --- |\n| fixed | Differed | Matches |\n",
                "## Broker\n| Finding | Classification |\n| --- | --- |\n| row three | x |\n",
                "## Unclassified\n| row four | x |\n",
                "## Empty\n",
            ),
        )
        .unwrap();
        let findings = Findings::read(&path).unwrap();
        assert_eq!(findings.sections["Consumer"], ["row one", "row two"]);
        assert_eq!(findings.sections["Broker"], ["row three"]);
        assert!(findings.sections["Empty"].is_empty());
        assert!(findings.sections["Unclassified"].is_empty());
        assert_eq!(findings.sections.len(), 4);
        assert!(findings.problem_with("Consumer: fixed").is_some());
        assert!(findings.problem_with("Consumer: memory engine").is_some());
        assert!(findings.problem_with("Consumer: Finding").is_some());
        assert!(findings.problem_with("Consumer: Looser").is_some());
    }

    #[test]
    fn wrong_lines_are_problems() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("expected-diffs.txt");
        fs::write(
            &path,
            concat!(
                "# comment\n",
                "\n",
                "* * trace:*:fetch:sessions | Consumer: The consumer fetches without a fetch session\n",
                "kafka offset-reset | Consumer: x\n",
                "kafka offset-reset run:java:m1:failed | Consumer: The consumer fetches\n",
                "kafka * outcome:* | Broker: missing\n",
                "kafka * outcome:* no citation\n",
            ),
        )
        .unwrap();
        let (expected, problems) = ExpectedDifference::read_all(&path, &findings()).unwrap();
        let display = path.display();
        assert_eq!(
            problems,
            [
                format!("{display}:4: needs TARGET SCENARIO KEY | SECTION: ROW"),
                format!(
                    "{display}:5: a key that starts with ('run:', 'mixed:', 'group:') can't be expected"
                ),
                format!(
                    "{display}:6: FINDINGS.md has no row that starts \"missing\" in \"Broker\""
                ),
                format!("{display}:7: needs TARGET SCENARIO KEY | SECTION: ROW"),
            ]
        );
        let lines: Vec<usize> = expected.iter().map(|entry| entry.line).collect();
        assert_eq!(lines, [3, 6]);
        assert!(expected[0].matches("nisshi", "cooperative-join", "trace:m2:fetch:sessions"));
        assert!(!expected[0].matches(
            "nisshi",
            "cooperative-join",
            "librdkafka:trace:m2:fetch:sessions"
        ));
    }

    #[test]
    fn the_confluent_takeover_rule_accepts_only_the_first_unsupported_rebalance_of_m1() {
        // The crate's folder is `compat/client-diff/tool`, beside the files it reads.
        let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let findings = Findings::read(&folder.join("FINDINGS.md")).unwrap();
        let (expected, problems) =
            ExpectedDifference::read_all(&folder.join("expected-diffs.txt"), &findings).unwrap();
        assert_eq!(problems, Vec::<String>::new());

        assert!(accepted(
            &expected,
            "confluent:outcome:m1:events:only-confluent:error:enforce-rebalance:Unsupported"
        ));
        // A poll of m2 that times out while m2 waits at a barrier.
        assert!(!accepted(
            &expected,
            "confluent:outcome:m2:events:only-confluent:error:barrier:TimeoutException"
        ));
        assert!(!accepted(
            &expected,
            "confluent:outcome:m1:events:only-confluent:error:enforce-rebalance:Unsupported:2"
        ));
        assert!(!accepted(
            &expected,
            "confluent:outcome:m1:events:only-confluent:error:barrier:Unsupported"
        ));
    }

    /// Returns whether a line of `expected` accepts `key` in eager-takeover against Nisshi.
    fn accepted(expected: &[ExpectedDifference], key: &str) -> bool {
        expected
            .iter()
            .any(|line| line.matches("nisshi", "eager-takeover", key))
    }
}
