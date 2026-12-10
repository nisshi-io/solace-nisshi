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

use pkcs8::{
    EncryptedPrivateKeyInfoRef, SecretDocument,
    der::pem::{Error as Pkcs8PemError, PemLabel as _},
    pkcs5::Error as Pkcs5Error,
};
use rustls_pki_types::{
    PrivateKeyDer,
    pem::{Error as PemError, PemObject as _},
};

/// How the PEM stored a private key that [`private_key`] returned.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum KeyEncryption {
    /// The key was not encrypted, so a passphrase given for it was not used.
    Unencrypted,
    /// The key was an encrypted PKCS#8 key, and the passphrase decrypted it.
    Pkcs8,
}

/// Why [`private_key`] returned no key.
///
/// The message of a variant with a cause carries the cause, so `source()` does not return it:
/// a reporter that prints the chain would show it twice.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PrivateKeyError {
    /// The PEM has no private key section.
    #[error("no private key found")]
    NoPrivateKey,

    /// The PEM is malformed.
    #[error("the private key could not be read: {0}")]
    Pem(PemError),

    /// The key has legacy OpenSSL PEM encryption (`Proc-Type: 4,ENCRYPTED`), which derives its
    /// key with one round of MD5. `openssl pkcs8 -topk8` converts such a key.
    #[error("the private key uses legacy OpenSSL PEM encryption, which is not supported")]
    LegacyEncryption,

    /// The key is an encrypted PKCS#8 key, and the caller gave no passphrase.
    #[error("the private key is encrypted, and no passphrase was given")]
    PassphraseRequired,

    /// The passphrase did not decrypt the key, or the encrypted key is malformed.
    #[error("the private key could not be decrypted: {0}")]
    Decrypt(pkcs8::Error),

    /// The key is encrypted with an algorithm that this crate does not support. `algorithm` is
    /// its usual name, or its object identifier when it has none here. The passphrase is not
    /// at fault.
    #[error("the private key is encrypted with {algorithm}, which is not supported")]
    UnsupportedEncryption { algorithm: String },
}

const LEGACY_ENCRYPTION_HEADER: &[u8] = b"Proc-Type: 4,ENCRYPTED";
const ENCRYPTED_PKCS8_BEGIN: &[u8] = b"-----BEGIN ENCRYPTED PRIVATE KEY-----";
const ENCRYPTED_PKCS8_END: &[u8] = b"-----END ENCRYPTED PRIVATE KEY-----";

/// Returns the private key in `pem`, decrypted with `passphrase` if it is an encrypted PKCS#8
/// key, and how the PEM stored it.
///
/// An unencrypted key is a PKCS#8, SEC1 or RSA key. Sections of another kind are skipped, so
/// `pem` can also hold the certificate chain. When `pem` holds an encrypted PKCS#8 key, this
/// function returns that key, also when an unencrypted key comes before it.
///
/// A `Proc-Type: 4,ENCRYPTED` header anywhere in `pem` fails the call with
/// [`PrivateKeyError::LegacyEncryption`], also when `pem` holds another key.
///
/// A wrong passphrase can decrypt a key to bytes that are not the key, without an error. The
/// caller finds that out when it pairs the key with its certificate.
///
/// The caller owns `pem` and `passphrase`, and wipes them when it is done: this function keeps
/// no copy of either. The returned key is not wiped when it is dropped, because
/// [`PrivateKeyDer`] does not zeroize its bytes.
pub fn private_key(
    pem: &[u8],
    passphrase: Option<&[u8]>,
) -> Result<(PrivateKeyDer<'static>, KeyEncryption), PrivateKeyError> {
    // This check comes first, and it reads the whole of `pem`. Without it, the parser reports
    // a key with legacy encryption as malformed, and the caller cannot tell that the key
    // needs converting.
    if position(pem, LEGACY_ENCRYPTION_HEADER).is_some() {
        return Err(PrivateKeyError::LegacyEncryption);
    }

    if let Some(section) = encrypted_pkcs8_section(pem) {
        let passphrase = passphrase.ok_or(PrivateKeyError::PassphraseRequired)?;

        return decrypt_pkcs8(section, passphrase)
            .map(|key| (key, KeyEncryption::Pkcs8))
            .map_err(|cause| match unsupported_encryption(&cause) {
                Some(algorithm) => PrivateKeyError::UnsupportedEncryption { algorithm },
                None => PrivateKeyError::Decrypt(cause),
            });
    }

    match PrivateKeyDer::from_pem_slice(pem) {
        Ok(key) => Ok((key, KeyEncryption::Unencrypted)),
        Err(PemError::NoItemsFound) => Err(PrivateKeyError::NoPrivateKey),
        Err(cause) => Err(PrivateKeyError::Pem(cause)),
    }
}

/// Returns the offset of the first `needle` in `haystack`.
fn position(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

/// Returns the first encrypted PKCS#8 section of `pem`, from its BEGIN line through its END
/// line.
fn encrypted_pkcs8_section(pem: &[u8]) -> Option<&[u8]> {
    let start = position(pem, ENCRYPTED_PKCS8_BEGIN)?;
    let end = position(&pem[start..], ENCRYPTED_PKCS8_END)? + start + ENCRYPTED_PKCS8_END.len();
    Some(&pem[start..end])
}

fn decrypt_pkcs8(section: &[u8], passphrase: &[u8]) -> pkcs8::Result<PrivateKeyDer<'static>> {
    let section = str::from_utf8(section).map_err(|_| Pkcs8PemError::CharacterEncoding)?;
    let (label, encrypted) = SecretDocument::from_pem(section)?;
    EncryptedPrivateKeyInfoRef::validate_pem_label(label)?;

    let decrypted =
        EncryptedPrivateKeyInfoRef::try_from(encrypted.as_bytes())?.decrypt(passphrase)?;

    // `decrypted` is zeroized on drop. The copy in the `PrivateKeyDer` is not, because
    // `PrivatePkcs8KeyDer` does not zeroize on drop. An unencrypted key from `from_pem_slice`
    // has the same property.
    Ok(PrivateKeyDer::Pkcs8(decrypted.as_bytes().to_vec().into()))
}

/// Returns the name of the encryption algorithm that `error` reports as not supported, or
/// `None` when `error` reports something else, such as a wrong passphrase.
fn unsupported_encryption(error: &pkcs8::Error) -> Option<String> {
    const HMAC_WITH_SHA1: &str = "1.2.840.113549.2.7";
    const DES_CBC: &str = "1.3.14.3.2.7";

    match error {
        pkcs8::Error::EncryptedPrivateKey(Pkcs5Error::UnsupportedAlgorithm { oid }) => {
            Some(match oid.to_string().as_str() {
                HMAC_WITH_SHA1 => "PBKDF2 with HMAC-SHA1".to_owned(),
                DES_CBC => "DES-CBC".to_owned(),
                other => format!("algorithm {other}"),
            })
        }
        pkcs8::Error::EncryptedPrivateKey(Pkcs5Error::NoPbes1CryptSupport) => {
            Some("PBES1".to_owned())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use pkcs8::ObjectIdentifier;

    use super::*;

    fn unsupported_algorithm(oid: &str) -> pkcs8::Error {
        pkcs8::Error::EncryptedPrivateKey(Pkcs5Error::UnsupportedAlgorithm {
            oid: ObjectIdentifier::new_unwrap(oid),
        })
    }

    #[test]
    fn an_unsupported_algorithm_has_its_usual_name() {
        assert_eq!(
            Some("PBKDF2 with HMAC-SHA1".to_owned()),
            unsupported_encryption(&unsupported_algorithm("1.2.840.113549.2.7"))
        );
        assert_eq!(
            Some("DES-CBC".to_owned()),
            unsupported_encryption(&unsupported_algorithm("1.3.14.3.2.7"))
        );
        assert_eq!(
            Some("PBES1".to_owned()),
            unsupported_encryption(&pkcs8::Error::EncryptedPrivateKey(
                Pkcs5Error::NoPbes1CryptSupport
            ))
        );
    }

    #[test]
    fn an_unsupported_algorithm_without_a_name_here_has_its_object_identifier() {
        assert_eq!(
            Some("algorithm 1.2.3.4".to_owned()),
            unsupported_encryption(&unsupported_algorithm("1.2.3.4"))
        );
    }

    #[test]
    fn a_failed_decryption_is_not_an_unsupported_encryption() {
        assert_eq!(
            None,
            unsupported_encryption(&pkcs8::Error::EncryptedPrivateKey(
                Pkcs5Error::DecryptFailed
            ))
        );
    }
}
