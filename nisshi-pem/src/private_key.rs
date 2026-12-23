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
    EncryptedPrivateKeyInfoRef, ObjectIdentifier, SecretDocument,
    der::{
        ErrorKind,
        pem::{Error as Pkcs8PemError, PemLabel as _},
    },
    pkcs5::{EncryptionScheme, Error as Pkcs5Error, pbes2},
};
use rustls_pki_types::{
    PrivateKeyDer,
    pem::{Error as PemError, PemObject as _},
};

/// The encryption that the private key returned by [`private_key`] had in the PEM.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum KeyEncryption {
    /// The key was not encrypted, so a passphrase given for it was not used.
    Unencrypted,
    /// The key was an encrypted PKCS#8 key, and the passphrase decrypted it.
    EncryptedPkcs8,
}

/// Why [`private_key`] returned no key.
///
/// The message of a variant with a cause carries the cause, so `source()` does not return it:
/// a reporter that prints the chain would show it twice.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PrivateKeyError {
    /// The PEM has no private key section of a kind that this crate recognizes.
    #[error("no private key found")]
    NoPrivateKey,

    /// The PEM is malformed.
    #[error("the private key could not be read: {0}")]
    Pem(PemError),

    /// The key has legacy OpenSSL PEM encryption (`Proc-Type: 4,ENCRYPTED`), which derives the
    /// encryption key from the passphrase with one round of MD5.
    #[error("the private key uses legacy OpenSSL PEM encryption, which is not supported")]
    LegacyEncryption,

    /// The PEM has the BEGIN and END lines of an encrypted PKCS#8 key, and the caller gave no
    /// passphrase. The key between them can still be malformed.
    #[error("the private key is encrypted, and no passphrase was given")]
    PassphraseRequired,

    /// The encrypted key is malformed, its encryption parameters are invalid, or it has an
    /// encryption that this crate does not identify. The passphrase is not at fault.
    #[error("the encrypted private key is malformed, or its encryption is not supported: {0}")]
    UnreadableEncryptedKey(pkcs8::Error),

    /// The passphrase did not decrypt the key, or the encrypted data is invalid.
    #[error("the private key could not be decrypted: {0}")]
    Decrypt(pkcs8::Error),

    /// The key is encrypted with an algorithm that this crate does not support. `algorithm`
    /// names it for a message: its usual name, or the word "algorithm" and its object
    /// identifier. The passphrase is not at fault.
    #[error("the private key is encrypted with {algorithm}, which is not supported")]
    UnsupportedEncryption { algorithm: String },
}

/// DES in CBC mode. `pkcs8` has this constant only when its `des-insecure` feature is on.
const DES_CBC_OID: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.3.14.3.2.7");

const LEGACY_ENCRYPTION_HEADER: &[u8] = b"Proc-Type: 4,ENCRYPTED";
const ENCRYPTED_PKCS8_BEGIN: &[u8] = b"-----BEGIN ENCRYPTED PRIVATE KEY-----";
const ENCRYPTED_PKCS8_END: &[u8] = b"-----END ENCRYPTED PRIVATE KEY-----";

/// Returns the private key in `pem`, decrypted with `passphrase` if it is an encrypted PKCS#8
/// key, and the encryption that the key had in the PEM.
///
/// An unencrypted key is a PKCS#8, SEC1 or PKCS#1 key. Well-formed sections of another
/// kind are skipped, so `pem` can also hold the certificate chain. When `pem` holds an encrypted
/// PKCS#8 key, this function returns that key, also when an unencrypted key comes before it. Of
/// two encrypted keys, or two unencrypted keys, it returns the first.
///
/// A `Proc-Type: 4,ENCRYPTED` header anywhere in `pem` fails the call with
/// [`PrivateKeyError::LegacyEncryption`], also when `pem` holds another key.
///
/// A wrong passphrase can decrypt a key to bytes that are not the key, without an error. The
/// caller finds that out when it pairs the key with its certificate.
///
/// `pem` must come from a trusted source. The parameters in an encrypted key set the CPU
/// time and the memory that its decryption takes, and a malformed key can panic or abort the
/// process.
///
/// The caller owns `pem` and `passphrase`, and wipes them when it is done. The PEM parser's
/// working buffers can also hold the key, and they are freed without being wiped. The returned
/// key is not wiped when it is dropped, but the caller can call `zeroize` on it.
pub fn private_key(
    pem: &[u8],
    passphrase: Option<&[u8]>,
) -> Result<(PrivateKeyDer<'static>, KeyEncryption), PrivateKeyError> {
    // We look for legacy encryption before we parse `pem`, because the parser reports such a
    // key as malformed, and the caller then cannot tell that the key needs converting.
    if position(pem, LEGACY_ENCRYPTION_HEADER).is_some() {
        return Err(PrivateKeyError::LegacyEncryption);
    }

    if let Some(section) = encrypted_pkcs8_section(pem) {
        let passphrase = passphrase.ok_or(PrivateKeyError::PassphraseRequired)?;

        return decrypt_pkcs8(section, passphrase).map(|key| (key, KeyEncryption::EncryptedPkcs8));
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

fn decrypt_pkcs8(
    section: &[u8],
    passphrase: &[u8],
) -> Result<PrivateKeyDer<'static>, PrivateKeyError> {
    let document =
        encrypted_pkcs8_document(section).map_err(PrivateKeyError::UnreadableEncryptedKey)?;

    let encrypted = EncryptedPrivateKeyInfoRef::try_from(document.as_bytes()).map_err(|cause| {
        unsupported_encryption_or(PrivateKeyError::UnreadableEncryptedKey, cause)
    })?;

    if let Some(algorithm) = refused_encryption(&encrypted.encryption_algorithm) {
        return Err(PrivateKeyError::UnsupportedEncryption { algorithm });
    }

    let decrypted = encrypted
        .decrypt(passphrase)
        .map_err(|cause| unsupported_encryption_or(decryption_error, cause))?;

    // `decrypted` is zeroized on drop. The copy in the `PrivateKeyDer` is not, because
    // `PrivatePkcs8KeyDer` does not zeroize on drop. An unencrypted key from `from_pem_slice`
    // has the same property.
    Ok(PrivateKeyDer::Pkcs8(decrypted.as_bytes().to_vec().into()))
}

fn encrypted_pkcs8_document(section: &[u8]) -> pkcs8::Result<SecretDocument> {
    let section = str::from_utf8(section).map_err(|_| Pkcs8PemError::CharacterEncoding)?;
    let (label, encrypted) = SecretDocument::from_pem(section)?;
    EncryptedPrivateKeyInfoRef::validate_pem_label(label)?;
    Ok(encrypted)
}

/// Returns the name of the algorithm in `scheme` that this crate refuses, or `None` if it
/// refuses none.
///
/// `pkcs8` has a feature for each of these algorithms. Cargo turns a feature on for the whole
/// program when any dependency asks for it, so without this check another crate would decide
/// which keys this one accepts.
fn refused_encryption(scheme: &EncryptionScheme) -> Option<String> {
    let parameters = scheme.pbes2()?;
    let prf = parameters.kdf.pbkdf2().map(|kdf| kdf.prf.oid());

    [prf, Some(parameters.encryption.oid())]
        .into_iter()
        .flatten()
        .find(|oid| [pbes2::HMAC_WITH_SHA1_OID, DES_CBC_OID].contains(oid))
        .map(algorithm_name)
}

/// Returns the error for a decryption that failed with `cause`. The parser accepts encryption
/// parameters with invalid values, so only the decryption reports them.
fn decryption_error(cause: pkcs8::Error) -> PrivateKeyError {
    match cause {
        pkcs8::Error::EncryptedPrivateKey(Pkcs5Error::AlgorithmParametersInvalid { .. }) => {
            PrivateKeyError::UnreadableEncryptedKey(cause)
        }
        _ => PrivateKeyError::Decrypt(cause),
    }
}

/// Returns [`PrivateKeyError::UnsupportedEncryption`] if `cause` names an algorithm that is not
/// supported, or else the `otherwise` error with `cause`.
fn unsupported_encryption_or(
    otherwise: fn(pkcs8::Error) -> PrivateKeyError,
    cause: pkcs8::Error,
) -> PrivateKeyError {
    match unsupported_encryption(&cause) {
        Some(algorithm) => PrivateKeyError::UnsupportedEncryption { algorithm },
        None => otherwise(cause),
    }
}

/// Returns the name of the encryption algorithm that `error` reports as not supported, or
/// `None` when `error` reports something else, such as a wrong passphrase.
fn unsupported_encryption(error: &pkcs8::Error) -> Option<String> {
    match error {
        pkcs8::Error::EncryptedPrivateKey(Pkcs5Error::UnsupportedAlgorithm { oid }) => {
            Some(algorithm_name(*oid))
        }
        pkcs8::Error::EncryptedPrivateKey(Pkcs5Error::NoPbes1CryptSupport) => {
            Some("PBES1".to_owned())
        }
        pkcs8::Error::Asn1(error) => match error.kind() {
            ErrorKind::OidUnknown { oid } => Some(algorithm_name(oid)),
            _ => None,
        },
        _ => None,
    }
}

/// Returns the usual name of the algorithm `oid`, or the word "algorithm" and `oid`.
fn algorithm_name(oid: ObjectIdentifier) -> String {
    match oid {
        pbes2::HMAC_WITH_SHA1_OID => "PBKDF2 with HMAC-SHA1".to_owned(),
        DES_CBC_OID => "DES-CBC".to_owned(),
        other => format!("algorithm {other}"),
    }
}

#[cfg(test)]
mod tests {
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
