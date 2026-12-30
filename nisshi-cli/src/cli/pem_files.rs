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

//! Reads the PEM and passphrase files that the TLS options name. Each error names the file.

use std::{
    fs::File,
    io::{self, Read},
    path::Path,
};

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
    /// Returns the command's error for `cause`, which stopped the read of the key in `filename`.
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

/// The most that we read of a PEM or passphrase file, so that an option which names a huge file by
/// mistake ends in an error and not in a process that runs out of memory. The number is somewhat
/// arbitrary: far above any real certificate bundle, and small enough to load by mistake.
const MAX_FILE_SIZE: u64 = 16 * 1024 * 1024;

/// Returns the contents of `filename`, which can be at most [`MAX_FILE_SIZE`] bytes.
///
/// The limit is here and not in `nisshi_pem`, which is given contents that are already in memory.
fn contents(filename: &Path) -> io::Result<Zeroizing<Vec<u8>>> {
    let file = File::open(filename)?;
    let length = file.metadata()?.len();

    read_bounded(file, length)
}

/// Reads `source` whole, if it holds at most `length` bytes, the length that its file reports, and
/// at most [`MAX_FILE_SIZE`]. A `length` of 0 sets no bound of its own, because a pipe reports 0.
fn read_bounded(source: impl Read, length: u64) -> io::Result<Zeroizing<Vec<u8>>> {
    /// `read_to_end` reads into an unwiped buffer of its own if the vector has less room than this.
    const SPARE_CAPACITY: usize = 64;

    let bound = match length {
        0 => MAX_FILE_SIZE,
        length => length.min(MAX_FILE_SIZE),
    };

    // A vector that grows leaves its old allocation behind unwiped, so we reserve all the room
    // that the read can use. We don't reserve `MAX_FILE_SIZE` for every file, because the wipe
    // overwrites the whole capacity.
    let capacity = usize::try_from(bound).map_err(io::Error::other)? + SPARE_CAPACITY;
    let mut contents = Zeroizing::new(Vec::with_capacity(capacity));

    let read = source.take(bound + 1).read_to_end(&mut contents)?;
    if u64::try_from(read).map_err(io::Error::other)? <= bound {
        Ok(contents)
    } else if bound == MAX_FILE_SIZE {
        Err(io::Error::new(
            io::ErrorKind::FileTooLarge,
            format!(
                "the file is larger than {} MiB",
                MAX_FILE_SIZE / 1024 / 1024
            ),
        ))
    } else {
        Err(io::Error::other("the file grew while it was read"))
    }
}

/// Reads PEM certificates from `filename`, which the user gave as `option`.
pub(super) fn certificate_chain(
    filename: &Path,
    option: &'static str,
) -> Result<Vec<CertificateDer<'static>>> {
    // The file can also hold the private key, when one bundle is given for both options, so
    // we wipe our copy of it.
    contents(filename)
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

/// Returns the contents of the passphrase file `filename`, which the user gave as `option`.
fn passphrase_file_contents(filename: &Path, option: &'static str) -> Result<Zeroizing<Vec<u8>>> {
    contents(filename).map_err(|cause| Error::TlsKeyPassphraseFile {
        option,
        path: filename.to_path_buf(),
        cause,
    })
}

/// Reads the private key from `filename`, and decrypts it with the passphrase in
/// `passphrase_file` if it is encrypted.
pub(super) fn private_key(
    filename: &Path,
    passphrase_file: Option<&Path>,
    options: KeyOptions,
) -> Result<PrivateKeyDer<'static>> {
    let passphrase_contents = passphrase_file
        .map(|file| passphrase_file_contents(file, options.passphrase_file))
        .transpose()?;
    let passphrase = passphrase_contents
        .as_ref()
        .and_then(|contents| nisshi_pem::passphrase(contents));

    let pem = contents(filename).map_err(|cause| Error::TlsPrivateKey {
        option: options.key,
        path: filename.to_path_buf(),
        cause: TlsPkiPemError::Io(cause),
    })?;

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
        assert_matches, fs,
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

    const PASSPHRASE: &str = "correct-horse";

    /// An RSA key that `openssl` encrypted, and that `PASSPHRASE` decrypts.
    const ENCRYPTED_KEY: &str = include_str!("../../tests/fixtures/tls/rsa-key-pkcs8-aes.pem");

    const LATIN1_COMMENT: &[u8] = b"Cl\xE9 priv\xE9e\n";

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

    /// Writes `contents` to a passphrase file in `directory`, and returns its path.
    fn passphrase_file(directory: &TempDir, contents: &str) -> PathBuf {
        let path = directory.path().join("passphrase");
        fs::write(&path, contents).unwrap();
        path
    }

    fn unencrypted_key() -> String {
        rcgen::generate_simple_self_signed(["localhost".to_owned()])
            .unwrap()
            .signing_key
            .serialize_pem()
    }

    #[test]
    fn a_passphrase_for_an_unencrypted_key_is_warned_about_once() {
        let (directory, path) = key_file(unencrypted_key());
        let passphrase = passphrase_file(&directory, "unused");

        let (key, warnings) = warnings_of(|| private_key(&path, Some(&passphrase), KEY_OPTIONS));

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
        let (directory, path) = key_file("not a pem file");
        let passphrase = passphrase_file(&directory, "unused");

        let (key, warnings) = warnings_of(|| private_key(&path, Some(&passphrase), KEY_OPTIONS));

        assert_matches!(
            key,
            Err(Error::TlsPrivateKey {
                option: "--key",
                path: named,
                cause: TlsPkiPemError::NoItemsFound,
            }) if named == path
        );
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
        let (directory, path) = key_file(ENCRYPTED_KEY);
        let passphrase = passphrase_file(&directory, PASSPHRASE);

        let (key, warnings) = warnings_of(|| private_key(&path, Some(&passphrase), KEY_OPTIONS));

        _ = key.expect("the passphrase decrypts the key");
        assert_eq!(Vec::<String>::new(), warnings);
    }

    #[test]
    fn a_wrong_passphrase_names_the_passphrase_option() {
        let (directory, path) = key_file(ENCRYPTED_KEY);
        let passphrase = passphrase_file(&directory, "not-the-passphrase");

        assert_matches!(
            private_key(&path, Some(&passphrase), KEY_OPTIONS),
            Err(Error::TlsKeyDecrypt {
                option: "--key-passphrase-file",
                path: named,
                cause: pkcs8::Error::EncryptedPrivateKey(_),
            }) if named == path
        );
    }

    #[test]
    fn text_before_the_key_does_not_have_to_be_utf8() {
        let (_directory, path) = key_file([LATIN1_COMMENT, unencrypted_key().as_bytes()].concat());

        _ = private_key(&path, None, KEY_OPTIONS).expect("a key after a Latin-1 comment");
    }

    #[test]
    fn text_around_an_encrypted_key_does_not_have_to_be_utf8() {
        let (directory, path) =
            key_file([LATIN1_COMMENT, ENCRYPTED_KEY.as_bytes(), LATIN1_COMMENT].concat());
        let passphrase = passphrase_file(&directory, PASSPHRASE);

        _ = private_key(&path, Some(&passphrase), KEY_OPTIONS)
            .expect("an encrypted key between Latin-1 comments");
    }

    /// Creates a file of `size` zero bytes in `directory`, and returns its path.
    fn file_of_size(directory: &TempDir, size: u64) -> PathBuf {
        let path = directory.path().join("sized");
        File::create(&path).unwrap().set_len(size).unwrap();
        path
    }

    #[test]
    fn a_file_of_the_largest_size_is_read() {
        let directory = tempfile::tempdir().unwrap();
        let path = file_of_size(&directory, MAX_FILE_SIZE);

        assert_eq!(MAX_FILE_SIZE, contents(&path).unwrap().len() as u64);
    }

    #[test]
    fn a_file_over_the_largest_size_is_refused_with_its_name_and_option() {
        let (directory, key) = key_file(ENCRYPTED_KEY);
        let large = file_of_size(&directory, MAX_FILE_SIZE + 1);

        assert_matches!(
            certificate_chain(&large, "--cert"),
            Err(Error::TlsCertificate {
                option: "--cert",
                path,
                cause: TlsPkiPemError::Io(cause),
            }) if path == large && cause.kind() == io::ErrorKind::FileTooLarge
        );
        assert_matches!(
            private_key(&large, None, KEY_OPTIONS),
            Err(Error::TlsPrivateKey {
                option: "--key",
                path,
                cause: TlsPkiPemError::Io(cause),
            }) if path == large && cause.kind() == io::ErrorKind::FileTooLarge
        );
        assert_matches!(
            private_key(&key, Some(&large), KEY_OPTIONS),
            Err(Error::TlsKeyPassphraseFile {
                option: "--key-passphrase-file",
                path,
                cause,
            }) if path == large && cause.kind() == io::ErrorKind::FileTooLarge
        );
    }

    /// Fails every read.
    struct FailingReader;

    impl Read for FailingReader {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("read past the bound"))
        }
    }

    #[test]
    fn the_read_stops_just_past_the_largest_size() {
        let source = io::repeat(0).take(MAX_FILE_SIZE + 1).chain(FailingReader);

        let error = read_bounded(source, MAX_FILE_SIZE + 2).expect_err("a source over the limit");

        assert_eq!(io::ErrorKind::FileTooLarge, error.kind(), "{error}");
    }

    #[test]
    fn a_source_that_reports_no_length_is_read_whole() {
        let pem = ENCRYPTED_KEY.as_bytes();

        assert_eq!(pem, read_bounded(pem, 0).unwrap().as_slice());
    }

    #[test]
    fn a_file_that_grows_while_it_is_read_is_refused() {
        let source = b"12345".as_slice().chain(FailingReader);

        let error = read_bounded(source, 4).expect_err("a source longer than its length");

        assert_eq!("the file grew while it was read", error.to_string());
    }

    #[test]
    fn a_small_file_gets_a_small_buffer() {
        let (_directory, path) = key_file("ten bytes.");

        let contents = contents(&path).unwrap();

        assert_eq!(b"ten bytes.", contents.as_slice());
        assert!(contents.capacity() < 1024, "{}", contents.capacity());
    }

    #[test]
    fn a_malformed_encrypted_key_names_the_key_option_and_not_the_passphrase() {
        let (directory, path) = key_file(
            "-----BEGIN ENCRYPTED PRIVATE KEY-----\nMIIBvTBX\n-----END ENCRYPTED PRIVATE KEY-----\n",
        );
        let passphrase = passphrase_file(&directory, PASSPHRASE);

        let error = private_key(&path, Some(&passphrase), KEY_OPTIONS).expect_err("a cut key");

        assert_matches!(
            &error,
            Error::TlsKeyUnreadableEncrypted { option: "--key", path: named, .. } if *named == path
        );
        // The path can hold any word, because the environment names the temporary directory.
        let message = error.to_string().replace(path.to_str().unwrap(), "");
        assert!(!message.contains("passphrase"), "{message}");
    }
}
