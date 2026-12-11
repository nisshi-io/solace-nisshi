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

//! Matches a name against a shell pattern, as Python's `fnmatch.fnmatchcase` does: `*` matches
//! any characters, `?` one character, `[SET]` one character of the set, which can hold ranges
//! such as `a-z`, and `[!SET]` one character outside it. Any other character matches itself,
//! and so does a `[` that no `]` closes.

/// Returns whether all of `name` matches `pattern`.
pub(crate) fn matches(name: &str, pattern: &str) -> bool {
    let name: Vec<char> = name.chars().collect();
    let tokens = tokens(&pattern.chars().collect::<Vec<_>>());

    // Each token but `*` matches one character. On a mismatch, the last `*` takes one more
    // character, and the match goes on after it.
    let (mut at_name, mut at_token) = (0, 0);
    let mut last_star: Option<(usize, usize)> = None;
    while at_name < name.len() {
        match tokens.get(at_token) {
            Some(Token::Star) => {
                last_star = Some((at_token, at_name));
                at_token += 1;
            }
            Some(token) if token.matches(name[at_name]) => {
                at_name += 1;
                at_token += 1;
            }
            _ => match last_star {
                Some((star, taken)) => {
                    at_token = star + 1;
                    at_name = taken + 1;
                    last_star = Some((star, taken + 1));
                }
                None => return false,
            },
        }
    }
    tokens[at_token..].iter().all(|token| *token == Token::Star)
}

#[derive(Debug, PartialEq, Eq)]
enum Token {
    Star,
    AnyCharacter,
    Character(char),
    Set {
        negated: bool,
        ranges: Vec<(char, char)>,
    },
}

impl Token {
    fn matches(&self, character: char) -> bool {
        match self {
            Self::Star | Self::AnyCharacter => true,
            Self::Character(expected) => *expected == character,
            Self::Set { negated, ranges } => {
                ranges
                    .iter()
                    .any(|(low, high)| (*low..=*high).contains(&character))
                    != *negated
            }
        }
    }
}

fn tokens(pattern: &[char]) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut at = 0;
    while let Some(&character) = pattern.get(at) {
        at += 1;
        match character {
            '*' => {
                if tokens.last() != Some(&Token::Star) {
                    tokens.push(Token::Star);
                }
            }
            '?' => tokens.push(Token::AnyCharacter),
            '[' => match set(pattern, at) {
                Some((token, end)) => {
                    tokens.push(token);
                    at = end;
                }
                None => tokens.push(Token::Character('[')),
            },
            _ => tokens.push(Token::Character(character)),
        }
    }
    tokens
}

/// Returns the set that starts at `start`, after its `[`, and the index after its `]`, or none
/// when no `]` closes it. A `]` right after the `[` or the `[!` belongs to the set.
fn set(pattern: &[char], start: usize) -> Option<(Token, usize)> {
    let mut end = start;
    if pattern.get(end) == Some(&'!') {
        end += 1;
    }
    if pattern.get(end) == Some(&']') {
        end += 1;
    }
    while pattern.get(end).is_some_and(|character| *character != ']') {
        end += 1;
    }
    if end >= pattern.len() {
        return None;
    }

    let (negated, members) = match &pattern[start..end] {
        ['!', members @ ..] => (true, members),
        members => (false, members),
    };
    let mut ranges = Vec::new();
    let mut at = 0;
    while let Some(&low) = members.get(at) {
        match (members.get(at + 1), members.get(at + 2)) {
            (Some('-'), Some(&high)) => {
                ranges.push((low, high));
                at += 3;
            }
            _ => {
                ranges.push((low, low));
                at += 1;
            }
        }
    }
    Some((Token::Set { negated, ranges }, end + 1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_as_python_fnmatchcase() {
        // Each expected value is what Python's `fnmatch.fnmatchcase(name, pattern)` returns.
        for (name, pattern, expected) in [
            ("trace:m1:apis:only-java:Fetch", "trace:*:apis:*", true),
            ("abc", "a?c", true),
            ("abc", "a?", false),
            ("", "*", true),
            ("", "", true),
            ("a", "", false),
            ("librdkafka:trace:m1", "librdkafka:*", true),
            ("x", "[xy]", true),
            ("z", "[xy]", false),
            ("z", "[!xy]", true),
            ("b", "[a-c]", true),
            ("d", "[a-c]", false),
            ("]", "[]]", true),
            ("a]", "[!]]]", true),
            ("[", "[", true),
            ("[a", "[a", true),
            ("a-b", "a[-]b", true),
            ("-", "[a-]", true),
            ("*", "[*]", true),
            ("ab", "a*b*", true),
            ("aXbYb", "a*b", true),
            ("aXbYc", "a*b", false),
            ("broker:rust:trace", "broker:*:trace", true),
            ("é", "?", true),
            ("a\nb", "a*b", true),
            ("c", "[c-a]", false),
            ("!", "[!]", false),
        ] {
            assert_eq!(matches(name, pattern), expected, "{name:?} {pattern:?}");
        }
    }
}
