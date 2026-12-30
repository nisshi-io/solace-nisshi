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

use std::assert_matches;

use nisshi_pem::{KeyEncryption, PrivateKeyError};
use pkcs8::{
    PrivateKeyInfoRef, SecretDocument,
    der::pem::{self, LineEnding},
};
use rcgen::KeyPair;
use rustls_pki_types::{PrivateKeyDer, pem::Error as PemError};

use crate::common::{
    self, EC_CERT, EC_KEY_ENCRYPTED, EC_KEY_ENCRYPTED_ARIA, EC_KEY_LEGACY_ENCRYPTED,
    ENCRYPTED_KEY_WITH_A_CUT_BODY, FIXTURE_PASSPHRASE, RSA_CERT, RSA_KEY_ENCRYPTED_3DES,
    RSA_KEY_ENCRYPTED_AES, RSA_KEY_ENCRYPTED_DES, RSA_KEY_ENCRYPTED_SCRYPT,
    RSA_KEY_ENCRYPTED_SHA1_PRF,
};

/// Returns the key of `pem`, which the fixture passphrase decrypts.
fn decrypted(pem: &str) -> PrivateKeyDer<'static> {
    let (key, encryption) =
        nisshi_pem::private_key(pem.as_bytes(), Some(FIXTURE_PASSPHRASE)).unwrap();
    assert_eq!(KeyEncryption::EncryptedPkcs8, encryption);
    key
}

/// Returns whether `key` is the private key of the certificate in `certificate_pem`.
fn is_key_of(key: &PrivateKeyDer<'_>, certificate_pem: &str) -> bool {
    let certificate = nisshi_pem::certificate_chain(certificate_pem.as_bytes())
        .unwrap()
        .remove(0);
    let key_pair = KeyPair::try_from(key).unwrap();
    let public_key = key_pair.public_key_raw();

    // The DER of a certificate holds the public key's bytes unchanged.
    certificate
        .windows(public_key.len())
        .any(|window| window == public_key)
}

/// Returns the key of `encrypted_pkcs8_pem` as an unencrypted PEM of the older format that
/// `label` names. A PKCS#8 key wraps the bytes of that format.
fn older_format(encrypted_pkcs8_pem: &str, label: &str) -> String {
    let key = decrypted(encrypted_pkcs8_pem);
    let key_info = PrivateKeyInfoRef::try_from(key.secret_der()).unwrap();
    pem::encode_string(label, LineEnding::LF, key_info.private_key.as_bytes()).unwrap()
}

#[test]
fn an_unencrypted_sec1_or_pkcs1_key_is_returned() {
    let sec1 = older_format(EC_KEY_ENCRYPTED, "EC PRIVATE KEY");
    let pkcs1 = older_format(RSA_KEY_ENCRYPTED_AES, "RSA PRIVATE KEY");

    assert_matches!(
        nisshi_pem::private_key(sec1.as_bytes(), None),
        Ok((PrivateKeyDer::Sec1(_), KeyEncryption::Unencrypted))
    );
    assert_matches!(
        nisshi_pem::private_key(pkcs1.as_bytes(), None),
        Ok((PrivateKeyDer::Pkcs1(_), KeyEncryption::Unencrypted))
    );
}

#[test]
fn an_unencrypted_key_is_returned() {
    let (key, encryption) =
        nisshi_pem::private_key(common::unencrypted_key().as_bytes(), None).unwrap();

    assert_matches!(key, PrivateKeyDer::Pkcs8(_));
    assert_eq!(KeyEncryption::Unencrypted, encryption);
}

#[test]
fn a_passphrase_for_an_unencrypted_key_is_reported_as_unused() {
    let pem = common::unencrypted_key();
    let (without_passphrase, _) = nisshi_pem::private_key(pem.as_bytes(), None).unwrap();

    let (key, encryption) = nisshi_pem::private_key(pem.as_bytes(), Some(b"unused")).unwrap();

    assert_eq!(without_passphrase, key);
    assert_eq!(KeyEncryption::Unencrypted, encryption);
}

#[test]
fn an_encrypted_ec_key_is_decrypted_with_its_passphrase() {
    let key = decrypted(EC_KEY_ENCRYPTED);

    assert_matches!(key, PrivateKeyDer::Pkcs8(_));
    assert!(is_key_of(&key, EC_CERT));
}

#[test]
fn the_three_rsa_fixtures_decrypt_to_the_same_key() {
    let from_aes = decrypted(RSA_KEY_ENCRYPTED_AES);

    assert!(is_key_of(&from_aes, RSA_CERT));
    assert_eq!(from_aes, decrypted(RSA_KEY_ENCRYPTED_3DES));
    assert_eq!(from_aes, decrypted(RSA_KEY_ENCRYPTED_SCRYPT));
}

#[test]
fn a_wrong_passphrase_fails_to_decrypt() {
    assert_matches!(
        nisshi_pem::private_key(EC_KEY_ENCRYPTED.as_bytes(), Some(b"not-the-passphrase")),
        Err(PrivateKeyError::Decrypt(_))
    );
}

#[test]
fn an_encrypted_key_without_a_passphrase_requires_one() {
    assert_matches!(
        nisshi_pem::private_key(EC_KEY_ENCRYPTED.as_bytes(), None),
        Err(PrivateKeyError::PassphraseRequired)
    );
}

/// The passphrase is asked for before the encrypted section is parsed.
#[test]
fn a_malformed_encrypted_key_without_a_passphrase_requires_one() {
    assert_matches!(
        nisshi_pem::private_key(ENCRYPTED_KEY_WITH_A_CUT_BODY.as_bytes(), None),
        Err(PrivateKeyError::PassphraseRequired)
    );
}

#[test]
fn a_malformed_encrypted_key_is_unreadable() {
    assert_matches!(
        nisshi_pem::private_key(
            ENCRYPTED_KEY_WITH_A_CUT_BODY.as_bytes(),
            Some(FIXTURE_PASSPHRASE)
        ),
        Err(PrivateKeyError::UnreadableEncryptedKey(_))
    );
}

/// An encrypted section that is not UTF-8 is a malformed encrypted key.
#[test]
fn an_encrypted_key_that_is_not_utf8_is_unreadable() {
    let pem = [
        &b"-----BEGIN ENCRYPTED PRIVATE KEY-----\n\xFF\n"[..],
        b"-----END ENCRYPTED PRIVATE KEY-----\n",
    ]
    .concat();

    assert_matches!(
        nisshi_pem::private_key(&pem, Some(FIXTURE_PASSPHRASE)),
        Err(PrivateKeyError::UnreadableEncryptedKey(_))
    );
}

/// The passphrase is right, so the error must not blame it.
#[test]
fn an_encrypted_key_with_an_invalid_scrypt_cost_is_unreadable() {
    // The cost as a DER INTEGER: 16384 in the fixture. A scrypt cost must be a power of two.
    const COST: [u8; 4] = [0x02, 0x02, 0x40, 0x00];
    const INVALID_COST: [u8; 4] = [0x02, 0x02, 0x40, 0x01];

    let (label, document) = SecretDocument::from_pem(RSA_KEY_ENCRYPTED_SCRYPT).unwrap();
    let mut der = document.as_bytes().to_vec();
    let cost = der.windows(COST.len()).position(|w| w == COST).unwrap();
    der[cost..cost + COST.len()].copy_from_slice(&INVALID_COST);
    let pem = pem::encode_string(label, LineEnding::LF, &der).unwrap();

    assert_matches!(
        nisshi_pem::private_key(pem.as_bytes(), Some(FIXTURE_PASSPHRASE)),
        Err(PrivateKeyError::UnreadableEncryptedKey(_))
    );
}

/// A whole DER document that lacks the fields of an encrypted key gets past the PEM and DER
/// checks, which are what refuse a cut one.
#[test]
fn a_der_document_that_is_not_an_encrypted_key_is_unreadable() {
    const EMPTY_SEQUENCE: [u8; 2] = [0x30, 0x00];
    let pem = pem::encode_string("ENCRYPTED PRIVATE KEY", LineEnding::LF, &EMPTY_SEQUENCE).unwrap();

    assert_matches!(
        nisshi_pem::private_key(pem.as_bytes(), Some(FIXTURE_PASSPHRASE)),
        Err(PrivateKeyError::UnreadableEncryptedKey(_))
    );
}

/// The passphrase is right, so the error must name the algorithm and not blame the passphrase.
/// The tests build `pkcs8` with SHA-1 and DES turned on, so it is this crate that refuses them.
#[test]
fn an_unsupported_encryption_is_named() {
    assert_matches!(
        nisshi_pem::private_key(RSA_KEY_ENCRYPTED_SHA1_PRF.as_bytes(), Some(FIXTURE_PASSPHRASE)),
        Err(PrivateKeyError::UnsupportedEncryption { algorithm })
            if algorithm == "PBKDF2 with HMAC-SHA1"
    );
    assert_matches!(
        nisshi_pem::private_key(RSA_KEY_ENCRYPTED_DES.as_bytes(), Some(FIXTURE_PASSPHRASE)),
        Err(PrivateKeyError::UnsupportedEncryption { algorithm }) if algorithm == "DES-CBC"
    );
    assert_matches!(
        nisshi_pem::private_key(EC_KEY_ENCRYPTED_ARIA.as_bytes(), Some(FIXTURE_PASSPHRASE)),
        Err(PrivateKeyError::UnsupportedEncryption { algorithm })
            if algorithm == "algorithm 1.2.410.200046.1.1.12"
    );
}

#[test]
fn a_legacy_encrypted_key_is_refused_with_or_without_its_passphrase() {
    assert_matches!(
        nisshi_pem::private_key(EC_KEY_LEGACY_ENCRYPTED.as_bytes(), Some(FIXTURE_PASSPHRASE)),
        Err(PrivateKeyError::LegacyEncryption)
    );
    assert_matches!(
        nisshi_pem::private_key(EC_KEY_LEGACY_ENCRYPTED.as_bytes(), None),
        Err(PrivateKeyError::LegacyEncryption)
    );
}

/// The check for legacy encryption comes before every other rule, so one legacy key refuses a
/// PEM that also holds a key the crate can read.
#[test]
fn a_legacy_encrypted_key_refuses_a_pem_that_also_holds_a_readable_key() {
    for readable in [EC_KEY_ENCRYPTED.to_owned(), common::unencrypted_key()] {
        assert_matches!(
            nisshi_pem::private_key(
                format!("{readable}{EC_KEY_LEGACY_ENCRYPTED}").as_bytes(),
                Some(FIXTURE_PASSPHRASE)
            ),
            Err(PrivateKeyError::LegacyEncryption)
        );
    }
}

#[test]
fn an_encrypted_key_wins_over_an_unencrypted_key_before_it() {
    let pem = format!("{}{EC_KEY_ENCRYPTED}", common::unencrypted_key());

    let (key, encryption) =
        nisshi_pem::private_key(pem.as_bytes(), Some(FIXTURE_PASSPHRASE)).unwrap();

    assert_eq!(decrypted(EC_KEY_ENCRYPTED), key);
    assert_eq!(KeyEncryption::EncryptedPkcs8, encryption);
    // The unencrypted key does not stand in for the encrypted one.
    assert_matches!(
        nisshi_pem::private_key(pem.as_bytes(), None),
        Err(PrivateKeyError::PassphraseRequired)
    );
}

#[test]
fn the_first_of_two_encrypted_keys_wins() {
    let pem = format!("{EC_KEY_ENCRYPTED}{RSA_KEY_ENCRYPTED_AES}");

    assert_eq!(decrypted(EC_KEY_ENCRYPTED), decrypted(&pem));
}

#[test]
fn the_first_of_two_unencrypted_keys_wins() {
    let first = common::unencrypted_key();
    let (expected, _) = nisshi_pem::private_key(first.as_bytes(), None).unwrap();

    let (key, _) = nisshi_pem::private_key(
        format!("{first}{}", common::unencrypted_key()).as_bytes(),
        None,
    )
    .unwrap();

    assert_eq!(expected, key);
}

#[test]
fn a_certificate_beside_the_key_is_skipped() {
    let bundle = format!("{RSA_CERT}{RSA_KEY_ENCRYPTED_AES}");

    assert_eq!(decrypted(RSA_KEY_ENCRYPTED_AES), decrypted(&bundle));
}

#[test]
fn a_certificate_in_place_of_the_key_is_no_private_key() {
    assert_matches!(
        nisshi_pem::private_key(EC_CERT.as_bytes(), None),
        Err(PrivateKeyError::NoPrivateKey)
    );
}

#[test]
fn text_that_is_not_pem_is_no_private_key() {
    assert_matches!(
        nisshi_pem::private_key(b"not a pem file", Some(FIXTURE_PASSPHRASE)),
        Err(PrivateKeyError::NoPrivateKey)
    );
}

/// An encrypted section counts only when it has both its BEGIN line and its END line. Without
/// the END line, the PEM is reported as malformed, before a passphrase is asked for.
#[test]
fn an_encrypted_key_without_its_end_line_is_malformed() {
    let cut = EC_KEY_ENCRYPTED
        .split_once("-----END ENCRYPTED PRIVATE KEY-----")
        .map(|(before_end_line, _)| before_end_line)
        .unwrap();

    assert_matches!(
        nisshi_pem::private_key(cut.as_bytes(), None),
        Err(PrivateKeyError::Pem(PemError::MissingSectionEnd { .. }))
    );
}
