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

//! The TLS and SASL options that every tool connecting to a broker shares.

/// Returns the passphrase that the contents of a passphrase file hold, or `None` when they
/// hold none.
///
/// The passphrase is `file_contents` without its trailing line endings, because an editor or
/// `echo` adds one that is not part of the passphrase. Empty contents mean "no passphrase",
/// as OpenSSL reads a `file:` password source.
pub fn passphrase(file_contents: &[u8]) -> Option<&[u8]> {
    let length = file_contents
        .iter()
        .rposition(|byte| *byte != b'\n' && *byte != b'\r')
        .map_or(0, |last| last + 1);

    (length > 0).then(|| &file_contents[..length])
}
