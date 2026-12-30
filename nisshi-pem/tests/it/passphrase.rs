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

#[test]
fn a_trailing_newline_is_not_part_of_the_passphrase() {
    assert_eq!(Some(&b"pw"[..]), nisshi_pem::passphrase(b"pw\n"));
}

#[test]
fn every_trailing_carriage_return_and_newline_is_dropped() {
    assert_eq!(Some(&b"pw"[..]), nisshi_pem::passphrase(b"pw\r\n\n"));
    assert_eq!(Some(&b"pw"[..]), nisshi_pem::passphrase(b"pw\n\r\r"));
}

#[test]
fn contents_without_a_line_ending_are_the_passphrase() {
    assert_eq!(Some(&b"pw"[..]), nisshi_pem::passphrase(b"pw"));
}

#[test]
fn only_trailing_line_endings_are_dropped() {
    assert_eq!(Some(&b" p w \t"[..]), nisshi_pem::passphrase(b" p w \t\n"));
    assert_eq!(
        Some(&b"\npw\nmore"[..]),
        nisshi_pem::passphrase(b"\npw\nmore\n")
    );
}

#[test]
fn empty_contents_hold_no_passphrase() {
    assert_eq!(None, nisshi_pem::passphrase(b""));
}

#[test]
fn contents_of_line_endings_only_hold_no_passphrase() {
    assert_eq!(None, nisshi_pem::passphrase(b"\n"));
    assert_eq!(None, nisshi_pem::passphrase(b"\r\n\r\n"));
}
