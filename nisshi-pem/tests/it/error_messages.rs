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

//! The message of each error variant. A message names no file and no option, because the
//! crate is given neither.

use nisshi_pem::{CertificateChainError, PrivateKeyError};
use rustls_pki_types::pem::Error as PemError;

#[test]
fn certificate_chain_error_messages() {
    assert_eq!(
        "no certificate found",
        CertificateChainError::NoCertificate.to_string()
    );
    assert_eq!(
        format!(
            "the certificates could not be read: {}",
            PemError::SectionTooLarge
        ),
        CertificateChainError::Pem(PemError::SectionTooLarge).to_string()
    );
}

#[test]
fn private_key_error_messages() {
    assert_eq!(
        "no private key found",
        PrivateKeyError::NoPrivateKey.to_string()
    );
    assert_eq!(
        format!(
            "the private key could not be read: {}",
            PemError::SectionTooLarge
        ),
        PrivateKeyError::Pem(PemError::SectionTooLarge).to_string()
    );
    assert_eq!(
        "the private key uses legacy OpenSSL PEM encryption, which is not supported",
        PrivateKeyError::LegacyEncryption.to_string()
    );
    assert_eq!(
        "the private key is encrypted, and no passphrase was given",
        PrivateKeyError::PassphraseRequired.to_string()
    );
    assert_eq!(
        format!(
            "the encrypted private key is malformed, or its encryption is not supported: {}",
            pkcs8::Error::ParametersMalformed
        ),
        PrivateKeyError::UnreadableEncryptedKey(pkcs8::Error::ParametersMalformed).to_string()
    );
    assert_eq!(
        format!(
            "the private key could not be decrypted: {}",
            pkcs8::Error::ParametersMalformed
        ),
        PrivateKeyError::Decrypt(pkcs8::Error::ParametersMalformed).to_string()
    );
    assert_eq!(
        "the private key is encrypted with PBES1, which is not supported",
        PrivateKeyError::UnsupportedEncryption {
            algorithm: "PBES1".to_owned()
        }
        .to_string()
    );
}
