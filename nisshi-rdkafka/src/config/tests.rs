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

use super::*;

#[test]
fn config_keeps_what_was_set() {
    let mut config = ClientConfig::new();
    _ = config
        .set("group.id", "orders")
        .set("debug", "all")
        .remove("debug")
        .set_log_level(RDKafkaLogLevel::Debug);

    assert_eq!(Some("orders"), config.get("group.id"));
    assert_eq!(None, config.get("debug"));
    assert_eq!(1, config.config_map().len());
    assert_eq!(RDKafkaLogLevel::Debug, config.log_level);
}

#[test]
fn debug_hides_secret_values() {
    let mut config = ClientConfig::new();
    _ = config
        .set("group.id", "orders")
        .set("sasl.password", "s3cr3t")
        .set("sasl.jaas.config", "password=\"s3cr3t\"")
        .set("ssl.key.pem", "s3cr3t");

    let debug = format!("{config:?}");
    assert!(debug.contains("orders"), "{debug}");
    assert!(!debug.contains("s3cr3t"), "{debug}");
}

#[test]
fn debug_hides_pem_certificates() {
    let mut config = ClientConfig::new();
    _ = config
        .set("ssl.truststore.certificates", "TRUSTSTORE-SENTINEL")
        .set("ssl.ca.pem", "CA-SENTINEL");

    let debug = format!("{config:?}");
    assert!(!debug.contains("TRUSTSTORE-SENTINEL"), "{debug}");
    assert!(!debug.contains("CA-SENTINEL"), "{debug}");
}

#[test]
fn secret_keys_are_recognized() {
    for key in [
        "sasl.password",
        "sasl.jaas.config",
        "ssl.keystore.key",
        "ssl.key.pem",
        "ssl.key.password",
        "sasl.oauthbearer.client.secret",
        "ssl.keystore.certificate.chain",
        "ssl.truststore.certificates",
        "ssl.ca.pem",
        "ssl.certificate.pem",
    ] {
        assert!(is_secret(key), "{key}");
    }
    for key in [
        "group.id",
        "bootstrap.servers",
        "sasl.username",
        "ssl.truststore.location",
    ] {
        assert!(!is_secret(key), "{key}");
    }
}
