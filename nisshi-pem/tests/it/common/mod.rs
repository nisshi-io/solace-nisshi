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

//! The certificates and keys that the tests read. `openssl` wrote the files in
//! `tests/fixtures/`, so the tests check the crate against the output of `openssl`. None of the
//! keys protects anything.

/// The passphrase of every encrypted key.
pub(crate) const FIXTURE_PASSPHRASE: &[u8] = b"correct-horse";

/// Self-signed P-256 certificate:
/// `openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj /CN=localhost -days 1`
pub(crate) const EC_CERT: &str = include_str!("../../fixtures/ec-cert.pem");

/// The P-256 key as PBES2 / PBKDF2-HMAC-SHA256 (100 000 iterations) / AES-256-CBC:
/// `openssl pkcs8 -topk8 -v2 aes-256-cbc -v2prf hmacWithSHA256 -iter 100000`
pub(crate) const EC_KEY_ENCRYPTED: &str = include_str!("../../fixtures/ec-key-pkcs8-encrypted.pem");

/// The P-256 key with legacy OpenSSL PEM encryption: `openssl ec -aes256`
pub(crate) const EC_KEY_LEGACY_ENCRYPTED: &str =
    include_str!("../../fixtures/ec-key-legacy-encrypted.pem");

/// The P-256 key as PBES2 / PBKDF2-HMAC-SHA256 (2048 iterations) / ARIA-256-CBC, which the
/// crate does not support:
/// `openssl pkcs8 -topk8 -v2 aria-256-cbc -v2prf hmacWithSHA256 -iter 2048`
pub(crate) const EC_KEY_ENCRYPTED_ARIA: &str = include_str!("../../fixtures/ec-key-pkcs8-aria.pem");

/// Self-signed RSA-2048 certificate:
/// `openssl req -x509 -newkey rsa:2048 -nodes -subj /CN=localhost -days 397`
pub(crate) const RSA_CERT: &str = include_str!("../../fixtures/rsa-cert.pem");

/// The RSA key as PBES2 / PBKDF2-HMAC-SHA256 (2048 iterations) / AES-256-CBC:
/// `openssl pkcs8 -topk8 -v2 aes-256-cbc -v2prf hmacWithSHA256 -iter 2048`
pub(crate) const RSA_KEY_ENCRYPTED_AES: &str = include_str!("../../fixtures/rsa-key-pkcs8-aes.pem");

/// The same RSA key as PBES2 / PBKDF2-HMAC-SHA256 (2048 iterations) / Triple DES CBC:
/// `openssl pkcs8 -topk8 -v2 des3 -v2prf hmacWithSHA256 -iter 2048`
pub(crate) const RSA_KEY_ENCRYPTED_3DES: &str =
    include_str!("../../fixtures/rsa-key-pkcs8-3des.pem");

/// The same RSA key as PBES2 / PBKDF2-HMAC-SHA256 (2048 iterations) / DES-CBC, which the crate
/// does not support:
/// `openssl pkcs8 -topk8 -v2 des-cbc -v2prf hmacWithSHA256 -iter 2048 -provider legacy -provider default`
pub(crate) const RSA_KEY_ENCRYPTED_DES: &str = include_str!("../../fixtures/rsa-key-pkcs8-des.pem");

/// The same RSA key as PBES2 / scrypt / AES-256-CBC: `openssl pkcs8 -topk8 -scrypt`
pub(crate) const RSA_KEY_ENCRYPTED_SCRYPT: &str =
    include_str!("../../fixtures/rsa-key-pkcs8-scrypt.pem");

/// The same RSA key as PBES2 / PBKDF2-HMAC-SHA1 (2048 iterations) / AES-256-CBC, the default
/// PRF of older OpenSSL releases, which the crate does not support:
/// `openssl pkcs8 -topk8 -v2 aes-256-cbc -v2prf hmacWithSHA1 -iter 2048`
pub(crate) const RSA_KEY_ENCRYPTED_SHA1_PRF: &str =
    include_str!("../../fixtures/rsa-key-pkcs8-sha1-prf.pem");

/// An encrypted PKCS#8 section whose body is not a whole key.
pub(crate) const ENCRYPTED_KEY_WITH_A_CUT_BODY: &str = "-----BEGIN ENCRYPTED PRIVATE KEY-----\nMIIBvTBXBgkqhkiG9w0BBQ0wSjApBgkqhkiG9w0BBQwwHAQI\n-----END ENCRYPTED PRIVATE KEY-----\n";

/// Returns a new unencrypted PKCS#8 private key, as PEM.
pub(crate) fn unencrypted_key() -> String {
    rcgen::generate_simple_self_signed(["localhost".to_owned()])
        .expect("self-signed")
        .signing_key
        .serialize_pem()
}
