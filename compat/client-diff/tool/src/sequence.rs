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

//! Finds the blocks in which two sequences differ, as Python's
//! `difflib.SequenceMatcher(None, left, right, autojunk=False).get_opcodes()` finds them.
//!
//! The comparison pairs the entries of a block that differs, and the key of each difference
//! names the pair, so another matching algorithm, such as Myers', would pair other entries
//! and give other keys than the ones that `expected-diffs.txt` lists.

use std::{collections::HashMap, hash::Hash, ops::Range};

/// What a block of the left sequence is in the right one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Tag {
    Equal,
    Replace,
    Delete,
    Insert,
}

/// A block of the left sequence, the block of the right sequence that takes its place, and
/// how they differ.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Opcode {
    pub(crate) tag: Tag,
    pub(crate) left: Range<usize>,
    pub(crate) right: Range<usize>,
}

/// Returns the blocks that turn `left` into `right`, in order, as `get_opcodes` does.
pub(crate) fn opcodes<T: Eq + Hash>(left: &[T], right: &[T]) -> Vec<Opcode> {
    let mut opcodes = Vec::new();
    let (mut at_left, mut at_right) = (0, 0);
    for block in matching_blocks(left, right) {
        let tag = match (at_left < block.left, at_right < block.right) {
            (true, true) => Some(Tag::Replace),
            (true, false) => Some(Tag::Delete),
            (false, true) => Some(Tag::Insert),
            (false, false) => None,
        };
        if let Some(tag) = tag {
            opcodes.push(Opcode {
                tag,
                left: at_left..block.left,
                right: at_right..block.right,
            });
        }
        at_left = block.left + block.size;
        at_right = block.right + block.size;
        if block.size > 0 {
            opcodes.push(Opcode {
                tag: Tag::Equal,
                left: block.left..at_left,
                right: block.right..at_right,
            });
        }
    }
    opcodes
}

/// A run of `size` equal entries, at `left` in the left sequence and `right` in the right one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Block {
    left: usize,
    right: usize,
    size: usize,
}

/// Returns the runs of equal entries that `get_matching_blocks` returns: the longest run, then
/// the longest runs on each side of it, in order, adjacent runs joined, and a last empty run
/// at the end of both sequences.
fn matching_blocks<T: Eq + Hash>(left: &[T], right: &[T]) -> Vec<Block> {
    let mut positions: HashMap<&T, Vec<usize>> = HashMap::new();
    for (index, entry) in right.iter().enumerate() {
        positions.entry(entry).or_default().push(index);
    }

    let mut blocks = Vec::new();
    let mut queue = vec![(0..left.len(), 0..right.len())];
    while let Some((left_range, right_range)) = queue.pop() {
        let block = longest_match(
            left,
            right,
            &positions,
            left_range.clone(),
            right_range.clone(),
        );
        if block.size == 0 {
            continue;
        }
        blocks.push(block);
        if left_range.start < block.left && right_range.start < block.right {
            queue.push((left_range.start..block.left, right_range.start..block.right));
        }
        if block.left + block.size < left_range.end && block.right + block.size < right_range.end {
            queue.push((
                block.left + block.size..left_range.end,
                block.right + block.size..right_range.end,
            ));
        }
    }
    blocks.sort();

    let mut joined: Vec<Block> = Vec::new();
    for block in blocks {
        match joined.last_mut() {
            Some(last)
                if last.left + last.size == block.left && last.right + last.size == block.right =>
            {
                last.size += block.size;
            }
            _ => joined.push(block),
        }
    }
    joined.push(Block {
        left: left.len(),
        right: right.len(),
        size: 0,
    });
    joined
}

/// Returns the longest run of equal entries in `left[left_range]` and `right[right_range]`, the
/// one that starts first in `left` when several are as long, and of those the one that starts
/// first in `right`, as `find_longest_match` does.
fn longest_match<T: Eq + Hash>(
    left: &[T],
    right: &[T],
    positions: &HashMap<&T, Vec<usize>>,
    left_range: Range<usize>,
    right_range: Range<usize>,
) -> Block {
    let mut best = Block {
        left: left_range.start,
        right: right_range.start,
        size: 0,
    };
    // The length of the run of equal entries that ends at each index of `right`, for the
    // previous index of `left`.
    let mut run_lengths: HashMap<usize, usize> = HashMap::new();
    for (index, entry) in left
        .iter()
        .enumerate()
        .take(left_range.end)
        .skip(left_range.start)
    {
        let mut next_lengths = HashMap::new();
        for &position in positions.get(entry).map_or(&[][..], Vec::as_slice) {
            if position < right_range.start {
                continue;
            }
            if position >= right_range.end {
                break;
            }
            let length = position
                .checked_sub(1)
                .and_then(|previous| run_lengths.get(&previous))
                .copied()
                .unwrap_or(0)
                + 1;
            _ = next_lengths.insert(position, length);
            if length > best.size {
                best = Block {
                    left: index + 1 - length,
                    right: position + 1 - length,
                    size: length,
                };
            }
        }
        run_lengths = next_lengths;
    }

    while best.left > left_range.start
        && best.right > right_range.start
        && left[best.left - 1] == right[best.right - 1]
    {
        best.left -= 1;
        best.right -= 1;
        best.size += 1;
    }
    while best.left + best.size < left_range.end
        && best.right + best.size < right_range.end
        && left[best.left + best.size] == right[best.right + best.size]
    {
        best.size += 1;
    }
    best
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Writes each opcode as TAG LEFT_START:LEFT_END/RIGHT_START:RIGHT_END, with the tag's
    /// first letter, as the cases below spell them.
    fn spelled(opcodes: &[Opcode]) -> String {
        opcodes
            .iter()
            .map(|opcode| {
                let tag = match opcode.tag {
                    Tag::Equal => 'e',
                    Tag::Replace => 'r',
                    Tag::Delete => 'd',
                    Tag::Insert => 'i',
                };
                format!(
                    "{tag}{}:{}/{}:{}",
                    opcode.left.start, opcode.left.end, opcode.right.start, opcode.right.end
                )
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    #[test]
    fn opcodes_match_python_difflib() {
        // Each case's opcodes are what Python's
        // `difflib.SequenceMatcher(None, list(left), list(right), autojunk=False).get_opcodes()`
        // returns: the first cases are chosen, and the others are random.
        for (left, right, expected) in [
            ("", "", ""),
            ("abc", "", "d0:3/0:0"),
            ("", "abc", "i0:0/0:3"),
            ("abc", "abc", "e0:3/0:3"),
            (
                "abcd",
                "acbd",
                "e0:1/0:1 i1:1/1:2 e1:2/2:3 d2:3/3:3 e3:4/3:4",
            ),
            ("aaab", "abaa", "i0:0/0:2 e0:2/2:4 d2:4/4:4"),
            ("abxcd", "abcd", "e0:2/0:2 d2:3/2:2 e3:5/2:4"),
            (
                "abcabba",
                "cbabac",
                "i0:0/0:2 e0:2/2:4 i2:2/4:5 e2:3/5:6 d3:7/6:6",
            ),
            (
                "JoinSyncHbHbLeave",
                "JoinSyncHbLeave",
                "e0:10/0:10 d10:12/10:10 e12:17/10:15",
            ),
            (
                "bdaaa",
                "abaad",
                "i0:0/0:1 e0:1/1:2 d1:2/2:2 e2:4/2:4 r4:5/4:5",
            ),
            ("abadaa", "ada", "d0:2/0:0 e2:5/0:3 d5:6/3:3"),
            ("abc", "bacbab", "i0:0/0:4 e0:2/4:6 d2:3/6:6"),
            ("aaabd", "dcddccbbba", "i0:0/0:9 e0:1/9:10 d1:5/10:10"),
            (
                "cdcdcaadb",
                "cbddaacccdda",
                "i0:0/0:8 e0:2/8:10 d2:3/10:10 e3:4/10:11 d4:5/11:11 e5:6/11:12 d6:9/12:12",
            ),
            ("c", "aacdcdc", "i0:0/0:2 e0:1/2:3 i1:1/3:7"),
            ("", "cbadabc", "i0:0/0:7"),
            ("bd", "dabddc", "i0:0/0:2 e0:2/2:4 i2:2/4:6"),
            ("dc", "dcdbbabbbba", "e0:2/0:2 i2:2/2:11"),
            (
                "bccabdc",
                "cbaddddda",
                "i0:0/0:1 e0:1/1:2 d1:3/2:2 e3:4/2:3 d4:5/3:3 e5:6/3:4 r6:7/4:9",
            ),
            ("dababdb", "c", "r0:7/0:1"),
            ("aaabacaab", "dbcccdaad", "i0:0/0:6 e0:2/6:8 r2:9/8:9"),
            (
                "ddcabac",
                "cdbabcbacac",
                "i0:0/0:1 e0:1/1:2 r1:2/2:5 e2:3/5:6 d3:4/6:6 e4:7/6:9 i7:7/9:11",
            ),
            ("cbcbcbbb", "bbdcaa", "d0:5/0:0 e5:7/0:2 r7:8/2:6"),
            (
                "cdcbcdccabab",
                "bcbdadc",
                "i0:0/0:1 e0:1/1:2 i1:1/2:5 e1:3/5:7 d3:12/7:7",
            ),
            (
                "aadbdbdcaddd",
                "abbbabdbdcb",
                "e0:1/0:1 i1:1/1:4 e1:2/4:5 d2:3/5:5 e3:8/5:10 r8:12/10:11",
            ),
            ("baaabdbb", "", "d0:8/0:0"),
            (
                "bcbc",
                "dbac",
                "i0:0/0:1 e0:1/1:2 i1:1/2:3 e1:2/3:4 d2:4/4:4",
            ),
            (
                "dbbadba",
                "bbbdaacdaabb",
                "d0:1/0:0 e1:3/0:2 i3:3/2:4 e3:4/4:5 i4:4/5:7 e4:5/7:8 i5:5/8:10 e5:6/10:11 r6:7/11:12",
            ),
            ("aada", "adcbcddbcbdb", "d0:1/0:0 e1:3/0:2 r3:4/2:12"),
            ("addcab", "abcabc", "e0:1/0:1 r1:3/1:2 e3:6/2:5 i6:6/5:6"),
            ("cb", "baddbbb", "d0:1/0:0 e1:2/0:1 i2:2/1:7"),
            (
                "ddcdbccacac",
                "ddadccaa",
                "e0:2/0:2 r2:3/2:3 e3:4/3:4 d4:5/4:4 e5:8/4:7 d8:9/7:7 e9:10/7:8 d10:11/8:8",
            ),
            ("baaccabcbdcd", "dc", "d0:9/0:0 e9:11/0:2 d11:12/2:2"),
            ("c", "", "d0:1/0:0"),
            (
                "bdacaacabaca",
                "acdcbab",
                "d0:2/0:0 e2:4/0:2 r4:6/2:3 e6:7/3:4 i7:7/4:5 e7:9/5:7 d9:12/7:7",
            ),
            ("b", "abbc", "i0:0/0:1 e0:1/1:2 i1:1/2:4"),
            ("cbcdbccaca", "", "d0:10/0:0"),
            ("", "bdbdadddcbb", "i0:0/0:11"),
            ("bbdca", "aa", "d0:4/0:0 e4:5/0:1 i5:5/1:2"),
        ] {
            let left: Vec<char> = left.chars().collect();
            let right: Vec<char> = right.chars().collect();
            assert_eq!(
                spelled(&opcodes(&left, &right)),
                expected,
                "{left:?} {right:?}"
            );
        }
    }

    #[test]
    fn a_long_run_without_repeats_matches_whole() {
        let left: Vec<u32> = (0..500).collect();
        let mut right = left.clone();
        right[250] = 1000;
        assert_eq!(
            opcodes(&left, &right),
            vec![
                Opcode {
                    tag: Tag::Equal,
                    left: 0..250,
                    right: 0..250
                },
                Opcode {
                    tag: Tag::Replace,
                    left: 250..251,
                    right: 250..251
                },
                Opcode {
                    tag: Tag::Equal,
                    left: 251..500,
                    right: 251..500
                },
            ]
        );
    }
}
