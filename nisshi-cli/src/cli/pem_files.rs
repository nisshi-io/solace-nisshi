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

//! Reads the PEM files that the TLS options name, and reports a file that cannot be used with
//! the option that named it.

use std::{fs, path::Path};

use nisshi_pem::{CertificateChainError, KeyEncryption, PrivateKeyError};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::Error as TlsPkiPemError};
use tracing::warn;
use zeroize::Zeroizing;

use crate::{Error, Result};

/// The options that name a private key and its passphrase file, so that an error names the flag
/// the user gave: the broker's or a client command's.
#[derive(Clone, Copy)]
pub(super) struct KeyOptions {
    pub(super) key: &'static str,
    pub(super) passphrase_file: &'static str,
}

impl KeyOptions {
    /// Returns the error for a key in `filename` that could not be read, with the option that
    /// the user must change.
    fn error(self, cause: PrivateKeyError, filename: &Path) -> Error {
        let path = filename.to_path_buf();

        match cause {
            PrivateKeyError::NoPrivateKey => Error::TlsPrivateKey {
                option: self.key,
                path,
                cause: TlsPkiPemError::NoItemsFound,
            },
            PrivateKeyError::Pem(cause) => Error::TlsPrivateKey {
                option: self.key,
                path,
                cause,
            },
            PrivateKeyError::LegacyEncryption => Error::TlsKeyLegacyEncrypted { path },
            PrivateKeyError::PassphraseRequired => Error::TlsKeyPassphraseRequired {
                option: self.passphrase_file,
                path,
            },
            PrivateKeyError::Decrypt(cause) => Error::TlsKeyDecrypt {
                option: self.passphrase_file,
                path,
                cause,
            },
            PrivateKeyError::UnsupportedEncryption { algorithm } => {
                Error::TlsKeyUnsupportedEncryption { path, algorithm }
            }
        }
    }
}

/// Reads PEM certificates from `filename`, which the user gave as `option`.
pub(super) fn certificate_chain(
    filename: &Path,
    option: &'static str,
) -> Result<Vec<CertificateDer<'static>>> {
    fs::read(filename)
        .map_err(TlsPkiPemError::Io)
        .and_then(|pem| {
            nisshi_pem::certificate_chain(&pem).map_err(|error| match error {
                CertificateChainError::NoCertificate => TlsPkiPemError::NoItemsFound,
                CertificateChainError::Pem(cause) => cause,
            })
        })
        .map_err(|cause| Error::TlsCertificate {
            option,
            path: filename.to_path_buf(),
            cause,
        })
}

/// Reads the passphrase file, if any, which the user gave as `option`. A file that holds no
/// passphrase means "no passphrase", as a mounted secret that is empty does.
pub(super) fn passphrase(
    filename: Option<&Path>,
    option: &'static str,
) -> Result<Option<Zeroizing<Vec<u8>>>> {
    let Some(filename) = filename else {
        return Ok(None);
    };

    let mut contents =
        fs::read(filename)
            .map(Zeroizing::new)
            .map_err(|cause| Error::TlsKeyPassphraseFile {
                option,
                path: filename.to_path_buf(),
                cause,
            })?;

    let length = nisshi_pem::passphrase(&contents).map(<[u8]>::len);

    Ok(length.map(|length| {
        contents.truncate(length);
        contents
    }))
}

/// Reads the private key from `filename`, and decrypts it with `passphrase` if it is encrypted.
pub(super) fn private_key(
    filename: &Path,
    passphrase: Option<&[u8]>,
    options: KeyOptions,
) -> Result<PrivateKeyDer<'static>> {
    let pem = fs::read_to_string(filename)
        .map(Zeroizing::new)
        .map_err(|cause| {
            options.error(PrivateKeyError::Pem(TlsPkiPemError::Io(cause)), filename)
        })?;

    // A wrong passphrase may still decrypt to well-padded garbage; the
    // certificate and key are compared by `with_single_cert` afterwards.
    let (key, encryption) = nisshi_pem::private_key(pem.as_bytes(), passphrase)
        .map_err(|cause| options.error(cause, filename))?;

    if passphrase.is_some() && encryption == KeyEncryption::Unencrypted {
        warn!(
            "TLS private key {} is not encrypted; {} ignored",
            filename.display(),
            options.passphrase_file
        );
    }

    Ok(key)
}
