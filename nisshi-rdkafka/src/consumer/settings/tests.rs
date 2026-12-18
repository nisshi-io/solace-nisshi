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

use super::*;

/// The outcome of a translation, with the settings' fields beside the Java configuration.
#[derive(Debug)]
struct Translated {
    java: JavaConfig,
    group_id: Option<String>,
    cooperative: bool,
}

fn translate(entries: &[(&str, &str)]) -> KafkaResult<Translated> {
    let config = entries
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect::<HashMap<_, _>>();
    ConsumerSettings::translate(&config).map(|(java, settings)| Translated {
        java,
        group_id: settings.group_id,
        cooperative: settings.cooperative,
    })
}

fn entry<'a>(translated: &'a Translated, key: &str) -> Option<&'a str> {
    translated.java.get(key)
}

#[test]
fn java_keys_pass_unchanged_with_one_record_per_poll() {
    let settings = translate(&[
        ("bootstrap.servers", "localhost:9092"),
        ("group.id", "orders"),
        ("auto.offset.reset", "earliest"),
        ("session.timeout.ms", "6000"),
        ("a.key.that.neither.consumer.knows", "x"),
    ])
    .unwrap();

    assert_eq!(
        Some("localhost:9092"),
        entry(&settings, "bootstrap.servers")
    );
    assert_eq!(Some("earliest"), entry(&settings, "auto.offset.reset"));
    assert_eq!(Some("6000"), entry(&settings, "session.timeout.ms"));
    assert_eq!(
        Some("x"),
        entry(&settings, "a.key.that.neither.consumer.knows")
    );
    assert_eq!(Some("1"), entry(&settings, "max.poll.records"));
    assert_eq!(Some("orders".to_owned()), settings.group_id);
    assert!(!settings.cooperative);
}

#[test]
fn librdkafka_names_of_java_keys_are_renamed() {
    let settings = translate(&[
        ("metadata.broker.list", "localhost:9092"),
        ("fetch.wait.max.ms", "100"),
        ("fetch.message.max.bytes", "2048"),
        ("auto.commit.enable", "false"),
        ("sasl.mechanisms", "PLAIN"),
    ])
    .unwrap();

    assert_eq!(
        Some("localhost:9092"),
        entry(&settings, "bootstrap.servers")
    );
    assert_eq!(Some("100"), entry(&settings, "fetch.max.wait.ms"));
    assert_eq!(Some("2048"), entry(&settings, "max.partition.fetch.bytes"));
    assert_eq!(Some("false"), entry(&settings, "enable.auto.commit"));
    assert_eq!(Some("PLAIN"), entry(&settings, "sasl.mechanism"));
    for (renamed, _) in RENAMED {
        assert_eq!(None, entry(&settings, renamed), "{renamed}");
    }
}

#[test]
fn renamed_key_beside_its_java_key_is_refused() {
    assert_matches!(
        translate(&[
            ("metadata.broker.list", "a:9092"),
            ("bootstrap.servers", "b:9092"),
        ]),
        Err(KafkaError::ClientConfig(RDKafkaConfRes::RD_KAFKA_CONF_INVALID, _, key, _))
            if key == "metadata.broker.list"
    );
}

#[test]
fn librdkafka_default_that_java_follows_is_dropped() {
    let settings = translate(&[
        ("bootstrap.servers", "localhost:9092"),
        ("enable.partition.eof", "false"),
        ("enable.auto.offset.store", "TRUE"),
    ])
    .unwrap();
    assert_eq!(None, entry(&settings, "enable.partition.eof"));
    assert_eq!(None, entry(&settings, "enable.auto.offset.store"));

    for (key, value) in [
        ("enable.partition.eof", "true"),
        ("enable.auto.offset.store", "false"),
    ] {
        assert_matches!(
            translate(&[("bootstrap.servers", "localhost:9092"), (key, value)]),
            Err(KafkaError::ClientConfig(RDKafkaConfRes::RD_KAFKA_CONF_INVALID, _, refused, _))
                if refused == key
        );
    }
}

#[test]
fn librdkafka_only_key_is_refused_by_name() {
    for key in [
        "debug",
        "statistics.interval.ms",
        "ssl.crl.location",
        "queued.min.messages",
    ] {
        assert_matches!(
            translate(&[("bootstrap.servers", "localhost:9092"), (key, "1")]),
            Err(KafkaError::ClientConfig(RDKafkaConfRes::RD_KAFKA_CONF_UNKNOWN, description, refused, _))
                if refused == key && description.contains("librdkafka")
        );
    }
}

#[test]
fn mock_cluster_keys_are_refused_with_a_hint_to_run_a_broker() {
    for key in ["test.mock.num.brokers", "test.mock.broker.rtt"] {
        assert_matches!(
            translate(&[("bootstrap.servers", "localhost:9092"), (key, "3")]),
            Err(KafkaError::ClientConfig(RDKafkaConfRes::RD_KAFKA_CONF_UNKNOWN, description, refused, _))
                if refused == key && description.contains("mock cluster")
        );
    }
}

#[test]
fn librdkafka_only_keys_are_not_java_keys() {
    for key in LIBRDKAFKA_ONLY {
        assert!(
            !RENAMED
                .iter()
                .any(|(renamed, java)| renamed == key || java == key),
            "{key}"
        );
        assert!(!JAVA_DEFAULT.iter().any(|(name, _)| name == key), "{key}");
    }
    assert!(LIBRDKAFKA_ONLY.windows(2).all(|pair| pair[0] < pair[1]));
}

#[test]
fn max_poll_records_and_other_group_protocols_are_refused() {
    assert_matches!(
        translate(&[("bootstrap.servers", "localhost:9092"), ("max.poll.records", "10")]),
        Err(KafkaError::ClientConfig(RDKafkaConfRes::RD_KAFKA_CONF_INVALID, _, key, _))
            if key == "max.poll.records"
    );
    assert_matches!(
        translate(&[("bootstrap.servers", "localhost:9092"), ("group.protocol", "consumer")]),
        Err(KafkaError::ClientConfig(RDKafkaConfRes::RD_KAFKA_CONF_INVALID, _, key, _))
            if key == "group.protocol"
    );
    let settings = translate(&[
        ("bootstrap.servers", "localhost:9092"),
        ("group.protocol", "CLASSIC"),
    ])
    .unwrap();
    assert_eq!(Some("CLASSIC"), entry(&settings, "group.protocol"));
}

#[test]
fn sasl_username_and_password_become_a_jaas_config() {
    for (mechanism, module) in [
        (
            "PLAIN",
            "org.apache.kafka.common.security.plain.PlainLoginModule",
        ),
        (
            "SCRAM-SHA-512",
            "org.apache.kafka.common.security.scram.ScramLoginModule",
        ),
        (
            "SCRAM-SHA-256",
            "org.apache.kafka.common.security.scram.ScramLoginModule",
        ),
    ] {
        let settings = translate(&[
            ("bootstrap.servers", "localhost:9092"),
            ("sasl.mechanisms", mechanism),
            ("sasl.username", "alice"),
            ("sasl.password", "secret"),
        ])
        .unwrap();
        assert_eq!(
            Some(format!("{module} required username=\"alice\" password=\"secret\";").as_str()),
            entry(&settings, "sasl.jaas.config")
        );
        assert_eq!(None, entry(&settings, "sasl.username"));
        assert_eq!(None, entry(&settings, "sasl.password"));
    }
}

#[test]
fn sasl_username_without_its_pair_or_mechanism_is_refused() {
    for entries in [
        &[("sasl.mechanism", "PLAIN"), ("sasl.username", "alice")][..],
        &[("sasl.mechanism", "PLAIN"), ("sasl.password", "secret")],
        &[("sasl.username", "alice"), ("sasl.password", "secret")],
        &[
            ("sasl.mechanism", "GSSAPI"),
            ("sasl.username", "alice"),
            ("sasl.password", "secret"),
        ],
        &[
            ("sasl.mechanism", "PLAIN"),
            ("sasl.username", "alice"),
            ("sasl.password", "secret"),
            ("sasl.jaas.config", "x"),
        ],
    ] {
        let error = translate(entries).unwrap_err();
        assert_matches!(
            &error,
            KafkaError::ClientConfig(RDKafkaConfRes::RD_KAFKA_CONF_INVALID, ..),
            "{entries:?}"
        );
        assert!(!error.to_string().contains("secret"), "{error}");
    }
}

#[test]
fn group_is_cooperative_only_when_every_assignor_is() {
    for (strategy, cooperative) in [
        ("cooperative-sticky", true),
        (
            "org.apache.kafka.clients.consumer.CooperativeStickyAssignor",
            true,
        ),
        (" cooperative-sticky , ", true),
        ("range,cooperative-sticky", false),
        ("range", false),
        ("", false),
    ] {
        let settings = translate(&[
            ("bootstrap.servers", "localhost:9092"),
            ("partition.assignment.strategy", strategy),
        ])
        .unwrap();
        assert_eq!(cooperative, settings.cooperative, "{strategy:?}");
    }
}

#[test]
fn empty_group_id_is_no_group() {
    let settings =
        translate(&[("bootstrap.servers", "localhost:9092"), ("group.id", " ")]).unwrap();
    assert_eq!(None, settings.group_id);
}

#[test]
fn refused_librdkafka_key_names_a_replacement_and_hides_its_value() {
    let error = translate(&[
        ("bootstrap.servers", "localhost:9092"),
        ("socket.timeout.ms", "1234"),
    ])
    .unwrap_err();
    assert!(
        error.to_string().contains("use request.timeout.ms"),
        "{error}"
    );
    assert!(!error.to_string().contains("1234"), "{error}");

    let error = translate(&[
        ("bootstrap.servers", "localhost:9092"),
        ("sasl.oauthbearer.client.secret", "s3cr3t"),
    ])
    .unwrap_err();
    assert!(!error.to_string().contains("s3cr3t"), "{error}");
    assert!(!format!("{error:?}").contains("s3cr3t"), "{error:?}");
}

#[test]
fn secret_in_a_refused_java_value_is_hidden() {
    let error = translate(&[
        ("sasl.mechanism", "PLAIN"),
        ("sasl.username", "alice"),
        ("sasl.password", "s3cr3t"),
        ("sasl.jaas.config", "s3cr3t"),
    ])
    .unwrap_err();
    assert!(!error.to_string().contains("s3cr3t"), "{error}");

    let translated = translate(&[
        ("bootstrap.servers", "localhost:9092"),
        ("sasl.mechanism", "PLAIN"),
        ("sasl.username", "alice"),
        ("sasl.password", "s3cr3t"),
    ])
    .unwrap();
    assert!(!format!("{translated:?}").contains("s3cr3t"));
}

#[test]
fn certificate_verification_off_is_refused_with_what_the_consumer_offers() {
    let error = translate(&[
        ("bootstrap.servers", "localhost:9092"),
        ("enable.ssl.certificate.verification", "false"),
    ])
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("ssl.endpoint.identification.algorithm= (empty) turns off only"),
        "{error}"
    );
    assert!(
        translate(&[
            ("bootstrap.servers", "localhost:9092"),
            ("enable.ssl.certificate.verification", "true"),
        ])
        .is_ok()
    );
}

#[test]
fn host_name_check_none_is_javas_empty_value() {
    let translated = translate(&[
        ("bootstrap.servers", "localhost:9092"),
        ("ssl.endpoint.identification.algorithm", "none"),
    ])
    .unwrap();
    assert_eq!(
        Some(""),
        entry(&translated, "ssl.endpoint.identification.algorithm")
    );
}

/// A directory of the test's own, removed when the value is dropped.
struct Scratch(std::path::PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("nisshi-rdkafka-{name}-{}", std::process::id()));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn file(&self, name: &str, content: &str) -> String {
        let path = self.0.join(name);
        fs::write(&path, content).unwrap();
        path.to_string_lossy().into_owned()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn ca_location_is_a_pem_trust_store_file_and_a_directory_is_refused() {
    let scratch = Scratch::new("ca");
    let ca = scratch.file("ca.pem", "CA");

    let translated =
        translate(&[("bootstrap.servers", "b:9092"), ("ssl.ca.location", &ca)]).unwrap();
    assert_eq!(
        Some(ca.as_str()),
        entry(&translated, "ssl.truststore.location")
    );
    assert_eq!(Some("PEM"), entry(&translated, "ssl.truststore.type"));
    assert_eq!(None, entry(&translated, "ssl.ca.location"));

    let directory = scratch.0.to_string_lossy().into_owned();
    for location in [directory.as_str(), "probe"] {
        assert_matches!(
            translate(&[("bootstrap.servers", "b:9092"), ("ssl.ca.location", location)]),
            Err(KafkaError::ClientConfig(RDKafkaConfRes::RD_KAFKA_CONF_INVALID, description, key, _))
                if key == "ssl.ca.location" && description.contains("one PEM file")
        );
    }

    assert_matches!(
        translate(&[
            ("bootstrap.servers", "b:9092"),
            ("ssl.ca.location", &ca),
            ("ssl.truststore.location", &ca),
        ]),
        Err(KafkaError::ClientConfig(
            RDKafkaConfRes::RD_KAFKA_CONF_INVALID,
            ..
        ))
    );
}

#[test]
fn ca_pem_is_an_inline_trust_store() {
    let translated = translate(&[("bootstrap.servers", "b:9092"), ("ssl.ca.pem", "CA")]).unwrap();
    assert_eq!(
        Some("CA"),
        entry(&translated, "ssl.truststore.certificates")
    );
    assert_eq!(Some("PEM"), entry(&translated, "ssl.truststore.type"));
}

#[test]
fn certificate_and_key_become_an_inline_key_store() {
    let scratch = Scratch::new("identity");
    let certificate = scratch.file("certificate.pem", "CHAIN");
    let key = scratch.file("key.pem", "KEY");

    for entries in [
        [
            ("ssl.certificate.location", certificate.as_str()),
            ("ssl.key.location", key.as_str()),
        ],
        [("ssl.certificate.pem", "CHAIN"), ("ssl.key.pem", "KEY")],
    ] {
        let translated =
            translate(&[("bootstrap.servers", "b:9092"), entries[0], entries[1]]).unwrap();
        assert_eq!(
            Some("CHAIN"),
            entry(&translated, "ssl.keystore.certificate.chain")
        );
        assert_eq!(Some("KEY"), entry(&translated, "ssl.keystore.key"));
        assert_eq!(Some("PEM"), entry(&translated, "ssl.keystore.type"));
        assert!(
            !format!("{translated:?}").contains("KEY\""),
            "{translated:?}"
        );
    }

    for entries in [
        &[("ssl.certificate.location", certificate.as_str())][..],
        &[("ssl.key.pem", "KEY")],
        &[
            ("ssl.certificate.pem", "CHAIN"),
            ("ssl.key.location", key.as_str()),
        ],
    ] {
        assert!(translate(entries).is_err(), "{entries:?}");
    }
}

/// Each value reaches the consumer as it was set, also with a character that a quoted JAAS
/// value escapes.
#[tokio::test]
async fn sasl_values_are_escaped_in_the_jaas_config() {
    for (value, quoted) in [
        (r"a\nb", r"a\\nb"),
        (r"abc\", r"abc\\"),
        ("a\"b", r#"a\"b"#),
        ("a b", "a b"),
        ("alice password=evil", "alice password=evil"),
    ] {
        let settings = translate(&[
            ("bootstrap.servers", "127.0.0.1:1"),
            ("security.protocol", "SASL_PLAINTEXT"),
            ("sasl.mechanism", "PLAIN"),
            ("sasl.username", value),
            ("sasl.password", value),
        ])
        .unwrap();
        assert_eq!(
            Some(
                format!(
                    "org.apache.kafka.common.security.plain.PlainLoginModule required \
                     username=\"{quoted}\" password=\"{quoted}\";"
                )
                .as_str()
            ),
            entry(&settings, "sasl.jaas.config"),
            "{value}"
        );
        // nisshi_client refuses a `sasl.jaas.config` that it can't read, such as a quoted
        // value that does not end.
        _ = nisshi_client::Consumer::new(settings.java).unwrap();
    }
}

#[test]
fn refusal_of_a_key_that_holds_a_secret_hides_its_value() {
    let scratch = Scratch::new("missing-key");
    let certificate = scratch.file("certificate.pem", "CHAIN");
    let error = translate(&[
        ("ssl.certificate.location", &certificate),
        ("ssl.key.location", "/nonexistent/s3cr3t.pem"),
    ])
    .unwrap_err();
    assert_matches!(
        &error,
        KafkaError::ClientConfig(RDKafkaConfRes::RD_KAFKA_CONF_INVALID, _, key, value)
            if key == "ssl.key.location" && value == "[hidden]"
    );
    assert!(!format!("{error:?}").contains("s3cr3t"), "{error:?}");
}
