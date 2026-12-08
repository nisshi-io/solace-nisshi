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

//! Reads a TLS certificate chain and its private key from PEM, for a program that serves or
//! opens TLS connections with Nisshi.
//!
//! The caller reads the files and passes their contents. The functions return the
//! [`rustls_pki_types`] values that a `rustls` configuration takes.
//!
//! ```
//! use nisshi_pem::KeyEncryption;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let chain_pem = include_bytes!("../tests/fixtures/ec-cert.pem");
//! let key_pem = include_bytes!("../tests/fixtures/ec-key-pkcs8-encrypted.pem");
//! let passphrase_file = b"correct-horse\n";
//!
//! let chain = nisshi_pem::certificate_chain(chain_pem)?;
//! let passphrase = nisshi_pem::passphrase(passphrase_file);
//! let (_key, encryption) = nisshi_pem::private_key(key_pem, passphrase)?;
//!
//! assert_eq!(1, chain.len());
//! assert_eq!(KeyEncryption::Pkcs8, encryption);
//! # Ok(())
//! # }
//! ```

mod certificate_chain;
mod passphrase;
mod private_key;

pub use certificate_chain::{CertificateChainError, certificate_chain};
pub use passphrase::passphrase;
pub use private_key::{KeyEncryption, PrivateKeyError, private_key};
