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

//! Reads the PEM files that the TLS options name, and reports a file that cannot be used with
//! the option that named it.

use std::{fs, io, path::Path};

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
            PrivateKeyError::UnreadableEncryptedKey(cause) => Error::TlsKeyUnreadableEncrypted {
                option: self.key,
                path,
                cause,
            },
            PrivateKeyError::Decrypt(cause) => Error::TlsKeyDecrypt {
                option: self.passphrase_file,
                path,
                cause,
            },
            PrivateKeyError::UnsupportedEncryption { algorithm } => {
                Error::TlsKeyUnsupportedEncryption { path, algorithm }
            }
            // `PrivateKeyError` is non-exhaustive. A variant that this match does not name is
            // reported as a key that could not be loaded, with the library's message as the
            // cause.
            unnamed => Error::TlsPrivateKey {
                option: self.key,
                path,
                cause: TlsPkiPemError::Io(io::Error::other(unnamed.to_string())),
            },
        }
    }
}

/// Reads PEM certificates from `filename`, which the user gave as `option`.
pub(super) fn certificate_chain(
    filename: &Path,
    option: &'static str,
) -> Result<Vec<CertificateDer<'static>>> {
    // The file can also hold the private key, when one bundle is given for both options, so
    // we wipe our copy of it.
    fs::read(filename)
        .map(Zeroizing::new)
        .map_err(TlsPkiPemError::Io)
        .and_then(|pem| {
            nisshi_pem::certificate_chain(&pem).map_err(|error| match error {
                CertificateChainError::NoCertificate => TlsPkiPemError::NoItemsFound,
                CertificateChainError::Pem(cause) => cause,
                // `CertificateChainError` is non-exhaustive. A variant that this match does not
                // name keeps its message, as the cause of `Error::TlsCertificate`.
                unnamed => TlsPkiPemError::Io(io::Error::other(unnamed.to_string())),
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
    let pem = fs::read(filename).map(Zeroizing::new).map_err(|cause| {
        options.error(PrivateKeyError::Pem(TlsPkiPemError::Io(cause)), filename)
    })?;

    // A wrong passphrase may still decrypt to well-padded garbage; the
    // certificate and key are compared by `with_single_cert` afterwards.
    let (key, encryption) = nisshi_pem::private_key(&pem, passphrase)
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

#[cfg(test)]
mod tests {
    use std::{
        assert_matches,
        path::PathBuf,
        sync::{Arc, Mutex},
    };

    use tempfile::TempDir;
    use tracing::{
        Event, Level, Subscriber,
        field::{Field, Visit},
    };
    use tracing_subscriber::{
        Layer,
        layer::{Context, SubscriberExt as _},
        registry,
    };

    use super::*;

    const KEY_OPTIONS: KeyOptions = KeyOptions {
        key: "--key",
        passphrase_file: "--key-passphrase-file",
    };

    const PASSPHRASE: &[u8] = b"correct-horse";

    /// A P-256 key that `PASSPHRASE` decrypts.
    const ENCRYPTED_KEY: &str =
        include_str!("../../../nisshi-pem/tests/fixtures/ec-key-pkcs8-encrypted.pem");

    /// The message of each WARN event, in the order of the events.
    #[derive(Clone, Default)]
    struct Warnings(Arc<Mutex<Vec<String>>>);

    impl<S: Subscriber> Layer<S> for Warnings {
        fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
            if *event.metadata().level() == Level::WARN {
                let mut message = Message(String::new());
                event.record(&mut message);
                self.0.lock().unwrap().push(message.0);
            }
        }
    }

    struct Message(String);

    impl Visit for Message {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.0 = format!("{value:?}");
            }
        }
    }

    /// Returns the outcome of `read`, and the warnings that it logged.
    fn warnings_of<T>(read: impl FnOnce() -> T) -> (T, Vec<String>) {
        let warnings = Warnings::default();
        let outcome = tracing::subscriber::with_default(registry().with(warnings.clone()), read);
        let logged = warnings.0.lock().unwrap().clone();
        (outcome, logged)
    }

    /// Writes `pem` to a key file in a new directory, and returns both.
    fn key_file(pem: impl AsRef<[u8]>) -> (TempDir, PathBuf) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("key.pem");
        fs::write(&path, pem).unwrap();
        (directory, path)
    }

    fn unencrypted_key() -> String {
        rcgen::generate_simple_self_signed(["localhost".to_owned()])
            .unwrap()
            .signing_key
            .serialize_pem()
    }

    #[test]
    fn a_passphrase_for_an_unencrypted_key_is_warned_about_once() {
        let (_directory, path) = key_file(unencrypted_key());

        let (key, warnings) = warnings_of(|| private_key(&path, Some(b"unused"), KEY_OPTIONS));

        _ = key.expect("a passphrase for an unencrypted key is ignored");
        assert_eq!(
            vec![format!(
                "TLS private key {} is not encrypted; --key-passphrase-file ignored",
                path.display()
            )],
            warnings
        );
    }

    /// The warning says that the key is not encrypted, so it waits until the key is read.
    #[test]
    fn a_passphrase_for_a_file_without_a_key_is_not_warned_about() {
        let (_directory, path) = key_file("not a pem file");

        let (key, warnings) = warnings_of(|| private_key(&path, Some(b"unused"), KEY_OPTIONS));

        assert_matches!(key, Err(Error::TlsPrivateKey { path: named, .. }) if named == path);
        assert_eq!(Vec::<String>::new(), warnings);
    }

    #[test]
    fn an_unencrypted_key_without_a_passphrase_is_not_warned_about() {
        let (_directory, path) = key_file(unencrypted_key());

        let (key, warnings) = warnings_of(|| private_key(&path, None, KEY_OPTIONS));

        _ = key.expect("an unencrypted key");
        assert_eq!(Vec::<String>::new(), warnings);
    }

    #[test]
    fn a_passphrase_that_decrypts_the_key_is_not_warned_about() {
        let (_directory, path) = key_file(ENCRYPTED_KEY);

        let (key, warnings) = warnings_of(|| private_key(&path, Some(PASSPHRASE), KEY_OPTIONS));

        _ = key.expect("the passphrase decrypts the key");
        assert_eq!(Vec::<String>::new(), warnings);
    }

    #[test]
    fn text_before_the_key_does_not_have_to_be_utf8() {
        let latin1_comment = b"Cl\xE9 priv\xE9e\n";
        let (_directory, path) =
            key_file([&latin1_comment[..], unencrypted_key().as_bytes()].concat());

        _ = private_key(&path, None, KEY_OPTIONS).expect("a key after a Latin-1 comment");
    }

    #[test]
    fn a_malformed_encrypted_key_names_the_key_option_and_not_the_passphrase() {
        let (_directory, path) = key_file(
            "-----BEGIN ENCRYPTED PRIVATE KEY-----\nMIIBvTBX\n-----END ENCRYPTED PRIVATE KEY-----\n",
        );

        let error = private_key(&path, Some(PASSPHRASE), KEY_OPTIONS).expect_err("a cut key");

        assert_matches!(
            &error,
            Error::TlsKeyUnreadableEncrypted { option: "--key", path: named, .. } if *named == path
        );
        assert!(!error.to_string().contains("passphrase"), "{error}");
    }
}
