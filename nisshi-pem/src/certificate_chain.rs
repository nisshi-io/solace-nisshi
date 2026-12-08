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

use rustls_pki_types::{
    CertificateDer,
    pem::{Error as PemError, PemObject as _},
};

/// Why [`certificate_chain`] returned no chain.
#[derive(Debug, thiserror::Error)]
pub enum CertificateChainError {
    /// The PEM has no `CERTIFICATE` section.
    #[error("no certificate found")]
    NoCertificate,

    /// The PEM is malformed.
    ///
    /// The message carries the cause, so `source()` does not return it: a reporter that prints
    /// the chain would show it twice.
    #[error("the certificates could not be read: {0}")]
    Pem(PemError),
}

/// Returns the certificate chain in `pem`: every `CERTIFICATE` section, in the order of the PEM.
///
/// Sections of another kind are skipped, so `pem` can also hold the private key.
pub fn certificate_chain(
    pem: &[u8],
) -> Result<Vec<CertificateDer<'static>>, CertificateChainError> {
    // We use `pem_reader_iter`, not `pem_slice_iter`, because it is the parser behind
    // `pem_file_iter`. The contents of a file then read here as that function reads the file.
    let chain = CertificateDer::pem_reader_iter(pem)
        .collect::<Result<Vec<_>, PemError>>()
        .map_err(CertificateChainError::Pem)?;

    if chain.is_empty() {
        Err(CertificateChainError::NoCertificate)
    } else {
        Ok(chain)
    }
}
