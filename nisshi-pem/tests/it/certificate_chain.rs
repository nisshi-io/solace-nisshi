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

use nisshi_pem::CertificateChainError;
use rustls_pki_types::pem::Error as PemError;

use crate::common::{self, EC_CERT, RSA_CERT, RSA_KEY_ENCRYPTED_AES};

#[test]
fn every_certificate_is_returned_in_the_order_of_the_pem() {
    let ec_certificate = nisshi_pem::certificate_chain(EC_CERT.as_bytes()).unwrap();
    let rsa_certificate = nisshi_pem::certificate_chain(RSA_CERT.as_bytes()).unwrap();
    assert_eq!((1, 1), (ec_certificate.len(), rsa_certificate.len()));

    let chain = nisshi_pem::certificate_chain(format!("{EC_CERT}{RSA_CERT}").as_bytes()).unwrap();

    assert_eq!([ec_certificate, rsa_certificate].concat(), chain);
}

#[test]
fn a_private_key_beside_the_certificate_is_skipped() {
    let bundle = format!("{RSA_CERT}{RSA_KEY_ENCRYPTED_AES}");

    let chain = nisshi_pem::certificate_chain(bundle.as_bytes()).unwrap();

    assert_eq!(
        nisshi_pem::certificate_chain(RSA_CERT.as_bytes()).unwrap(),
        chain
    );
}

#[test]
fn a_key_in_place_of_the_certificate_is_no_certificate() {
    assert_matches!(
        nisshi_pem::certificate_chain(common::unencrypted_key().as_bytes()),
        Err(CertificateChainError::NoCertificate)
    );
}

#[test]
fn text_that_is_not_pem_is_no_certificate() {
    assert_matches!(
        nisshi_pem::certificate_chain(b"not a pem file"),
        Err(CertificateChainError::NoCertificate)
    );
}

#[test]
fn a_certificate_without_its_end_line_is_malformed() {
    let cut = EC_CERT
        .split_once("-----END CERTIFICATE-----")
        .map(|(before_end_line, _)| before_end_line)
        .unwrap();

    assert_matches!(
        nisshi_pem::certificate_chain(cut.as_bytes()),
        Err(CertificateChainError::Pem(
            PemError::MissingSectionEnd { .. }
        ))
    );
}

/// The whole chain is refused, not shortened to the certificates before the malformed one.
#[test]
fn a_malformed_certificate_after_a_good_one_fails_the_chain() {
    let cut = RSA_CERT
        .split_once("-----END CERTIFICATE-----")
        .map(|(before_end_line, _)| before_end_line)
        .unwrap();

    assert_matches!(
        nisshi_pem::certificate_chain(format!("{EC_CERT}{cut}").as_bytes()),
        Err(CertificateChainError::Pem(
            PemError::MissingSectionEnd { .. }
        ))
    );
}
