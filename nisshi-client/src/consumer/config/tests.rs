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
use std::assert_matches;

use rcgen::{CertifiedKey, generate_simple_self_signed};

fn parse(entries: &[(&str, &str)]) -> Result<Settings, ConfigError> {
    Settings::parse(
        [("bootstrap.servers", "localhost:9092")]
            .iter()
            .chain(entries)
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned())),
    )
}

/// Returns the key of an `InvalidValue`, and fails for any other outcome.
fn invalid_key(entries: &[(&str, &str)]) -> String {
    match parse(entries) {
        Err(ConfigError::InvalidValue { key, .. }) => key,
        otherwise => panic!("expected an invalid value: {otherwise:?}"),
    }
}

/// The defaults of a consumer without these settings are those of Kafka 3.9.1's
/// `ConsumerConfig` and `CommonClientConfigs`, written out here rather than taken from the
/// parser's own defaults.
#[test]
fn defaults_are_kafkas() -> Result<(), ConfigError> {
    let settings = parse(&[("group.id", "g")])?;
    let consumer = &settings.consumer;
    let member = &consumer.member;
    let ms = Duration::from_millis;

    assert_eq!(1, consumer.fetch_min_bytes);
    assert_eq!(52_428_800, consumer.fetch_max_bytes);
    assert_eq!(ms(500), consumer.fetch_max_wait);
    assert_eq!(1_048_576, consumer.max_partition_fetch_bytes);
    assert_eq!(500, consumer.max_poll_records);
    assert_eq!(
        Some(OffsetResetStrategy::Latest),
        consumer.auto_offset_reset
    );
    assert!(consumer.enable_auto_commit);
    assert_eq!(ms(5_000), consumer.auto_commit_interval);
    assert_eq!(IsolationLevel::ReadUncommitted, consumer.isolation_level);
    assert!(consumer.check_crcs);
    assert_eq!(ms(60_000), consumer.default_api_timeout);
    assert_eq!(ms(300_000), consumer.metadata_max_age);
    assert_eq!(ms(50), consumer.reconnect_backoff);
    assert_eq!(ms(1_000), consumer.reconnect_backoff_max);
    assert_eq!(ms(45_000), member.session_timeout);
    assert_eq!(ms(3_000), member.heartbeat_interval);
    assert_eq!(ms(300_000), member.max_poll_interval);
    assert_eq!(ms(30_000), member.request_timeout);
    assert_eq!(ms(100), member.retry_backoff);
    assert_eq!(ms(1_000), member.retry_backoff_max);
    assert_eq!(
        vec![Assignor::Range, Assignor::CooperativeSticky],
        member.assignors
    );
    assert!(member.allow_auto_create_topics);
    assert_eq!(None, member.group_instance_id);
    assert_eq!(ms(10_000), settings.setup_timeout);
    assert_eq!(ms(30_000), settings.setup_timeout_max);
    assert_eq!(
        vec![Url::parse("tcp://localhost:9092").map_err(|_| ConfigError::Missing("url"))?],
        settings.bootstrap
    );
    assert!(settings.client_id.starts_with("consumer-g-"));
    Ok(())
}

#[test]
fn bootstrap_servers_is_required() {
    assert_eq!(
        Err(ConfigError::Missing("bootstrap.servers")),
        Settings::parse(Vec::new()).map(|_| ())
    );
}

#[test]
fn bootstrap_servers_takes_a_list_with_or_without_a_scheme() -> Result<(), ConfigError> {
    let settings = Settings::parse([(
        "bootstrap.servers".to_owned(),
        " a:1, PLAINTEXT://b:2,, [::1]:3 ".to_owned(),
    )])?;

    assert_eq!(
        ["tcp://a:1", "tcp://b:2", "tcp://[::1]:3"],
        settings
            .bootstrap
            .iter()
            .map(Url::as_str)
            .collect::<Vec<_>>()
            .as_slice()
    );
    Ok(())
}

#[test]
fn bootstrap_servers_refuses_an_address_without_a_port() {
    for servers in ["localhost", "localhost:x", ":9092", " , "] {
        assert_matches!(
            Settings::parse([("bootstrap.servers".to_owned(), servers.to_owned())]),
            Err(ConfigError::InvalidValue { key, .. }) if key == "bootstrap.servers",
            "{servers}"
        );
    }
}

#[test]
fn each_setting_reaches_the_consumer() -> Result<(), ConfigError> {
    let settings = parse(&[
        ("group.id", "g"),
        ("group.instance.id", "instance-1"),
        ("client.id", "me"),
        ("enable.auto.commit", " FALSE "),
        ("auto.commit.interval.ms", "1000"),
        ("auto.offset.reset", "earliest"),
        ("max.poll.records", "7"),
        ("isolation.level", "read_committed"),
        ("session.timeout.ms", "6000"),
        ("heartbeat.interval.ms", "2000"),
        ("max.poll.interval.ms", "9000"),
        ("fetch.min.bytes", "10"),
        ("fetch.max.bytes", "20"),
        ("fetch.max.wait.ms", "30"),
        ("max.partition.fetch.bytes", "40"),
        ("request.timeout.ms", "50"),
        ("default.api.timeout.ms", "60"),
        ("retry.backoff.ms", "70"),
        ("retry.backoff.max.ms", "80"),
        ("reconnect.backoff.ms", "90"),
        ("reconnect.backoff.max.ms", "100"),
        ("metadata.max.age.ms", "110"),
        (
            "partition.assignment.strategy",
            "roundrobin, org.apache.kafka.clients.consumer.StickyAssignor",
        ),
        ("allow.auto.create.topics", "false"),
        ("check.crcs", "false"),
        ("socket.connection.setup.timeout.ms", "120"),
        ("socket.connection.setup.timeout.max.ms", "130"),
    ])?;

    let consumer = &settings.consumer;
    let member = &consumer.member;
    let ms = Duration::from_millis;

    assert_eq!("me", settings.client_id);
    assert_eq!("g", member.group_id);
    assert_eq!(Some("instance-1"), member.group_instance_id.as_deref());
    assert!(!consumer.enable_auto_commit);
    assert_eq!(ms(1000), consumer.auto_commit_interval);
    assert_eq!(
        Some(OffsetResetStrategy::Earliest),
        consumer.auto_offset_reset
    );
    assert_eq!(7, consumer.max_poll_records);
    assert_eq!(IsolationLevel::ReadCommitted, consumer.isolation_level);
    assert_eq!(ms(6000), member.session_timeout);
    assert_eq!(ms(2000), member.heartbeat_interval);
    assert_eq!(ms(9000), member.max_poll_interval);
    assert_eq!(10, consumer.fetch_min_bytes);
    assert_eq!(20, consumer.fetch_max_bytes);
    assert_eq!(ms(30), consumer.fetch_max_wait);
    assert_eq!(40, consumer.max_partition_fetch_bytes);
    assert_eq!(ms(50), member.request_timeout);
    assert_eq!(ms(60), consumer.default_api_timeout);
    assert_eq!(ms(70), member.retry_backoff);
    assert_eq!(ms(80), member.retry_backoff_max);
    assert_eq!(ms(90), consumer.reconnect_backoff);
    assert_eq!(ms(100), consumer.reconnect_backoff_max);
    assert_eq!(ms(110), consumer.metadata_max_age);
    assert_eq!(
        vec![Assignor::RoundRobin, Assignor::Sticky],
        member.assignors
    );
    assert!(!member.allow_auto_create_topics);
    assert!(!consumer.check_crcs);
    assert_eq!(ms(120), settings.setup_timeout);
    assert_eq!(ms(130), settings.setup_timeout_max);
    Ok(())
}

#[test]
fn auto_offset_reset_none_has_no_strategy() -> Result<(), ConfigError> {
    assert_eq!(
        None,
        parse(&[("auto.offset.reset", "none")])?
            .consumer
            .auto_offset_reset
    );
    Ok(())
}

#[test]
fn every_assignor_class_and_short_name_is_known() -> Result<(), ConfigError> {
    for (class, assignor) in ASSIGNOR_CLASSES {
        for name in [class, assignor.as_ref()] {
            assert_eq!(
                vec![assignor],
                parse(&[("partition.assignment.strategy", name)])?
                    .consumer
                    .member
                    .assignors
            );
        }
    }
    Ok(())
}

/// Kafka's `ConfigDef` refuses each of these values with a `ConfigException` that names the key.
#[test]
fn bad_values_are_refused_with_their_key() {
    for (key, value) in [
        ("enable.auto.commit", "yes"),
        ("allow.auto.create.topics", "1"),
        ("check.crcs", ""),
        ("auto.commit.interval.ms", "-1"),
        ("auto.commit.interval.ms", "soon"),
        ("auto.offset.reset", "EARLIEST"),
        ("auto.offset.reset", "smallest"),
        ("max.poll.records", "0"),
        ("max.poll.records", "2147483648"),
        ("isolation.level", "READ_COMMITTED"),
        ("session.timeout.ms", "-5"),
        ("heartbeat.interval.ms", "1.5"),
        ("max.poll.interval.ms", "0"),
        ("fetch.min.bytes", "-1"),
        ("fetch.max.bytes", "-1"),
        ("fetch.max.wait.ms", "-1"),
        ("max.partition.fetch.bytes", "big"),
        ("request.timeout.ms", "-1"),
        ("default.api.timeout.ms", "-1"),
        ("retry.backoff.ms", "-1"),
        ("retry.backoff.max.ms", "x"),
        ("reconnect.backoff.ms", "-1"),
        ("reconnect.backoff.max.ms", "-1"),
        ("metadata.max.age.ms", "-1"),
        ("socket.connection.setup.timeout.ms", "-1"),
        ("socket.connection.setup.timeout.max.ms", "soon"),
        ("partition.assignment.strategy", "uniform"),
        ("partition.assignment.strategy", "com.example.MyAssignor"),
        ("group.instance.id", ""),
        ("group.instance.id", ".."),
        ("group.instance.id", "has space"),
        ("security.protocol", "TLS"),
    ] {
        assert_eq!(key, invalid_key(&[(key, value)]), "{key}={value}");
    }
}

#[test]
fn group_instance_id_longer_than_a_topic_name_is_refused() {
    let id = "i".repeat(MAX_GROUP_INSTANCE_ID_LENGTH + 1);
    assert_eq!(
        "group.instance.id",
        invalid_key(&[("group.instance.id", &id)])
    );
}

#[test]
fn invalid_value_message_is_kafkas() {
    assert_matches!(
        parse(&[("max.poll.records", "0")]).map_err(|error| error.to_string()),
        Err(message) if message == "Invalid value 0 for configuration max.poll.records: Value must be at least 1"
    );
}

#[test]
fn unknown_keys_are_ignored() -> Result<(), ConfigError> {
    let settings = parse(&[
        (
            "key.deserializer",
            "org.apache.kafka.common.serialization.StringDeserializer",
        ),
        ("no.such.key", "x"),
    ])?;
    assert_eq!(ConsumerConfig::new(None), settings.consumer);
    Ok(())
}

#[test]
fn generated_client_id_follows_kafka() -> Result<(), ConfigError> {
    let static_member = parse(&[("group.id", "g"), ("group.instance.id", "i")])?;
    assert_eq!("consumer-g-i", static_member.client_id);

    let first = parse(&[])?.client_id;
    let second = parse(&[])?.client_id;
    assert!(first.starts_with("consumer-null-"), "{first}");
    assert_ne!(first, second);
    Ok(())
}

#[test]
fn sasl_needs_a_supported_mechanism_and_credentials() {
    assert_eq!(
        "sasl.mechanism",
        invalid_key(&[("security.protocol", "SASL_PLAINTEXT")])
    );
    assert_eq!(
        Err(ConfigError::Missing("sasl.jaas.config")),
        parse(&[
            ("security.protocol", "sasl_plaintext"),
            ("sasl.mechanism", "PLAIN"),
        ])
        .map(|_| ())
    );
    assert_eq!(
        "sasl.jaas.config",
        invalid_key(&[
            ("security.protocol", "SASL_PLAINTEXT"),
            ("sasl.mechanism", "SCRAM-SHA-256"),
            ("sasl.jaas.config", "Module required username=\"u\";"),
        ])
    );
}

#[test]
fn sasl_takes_its_credentials_from_the_jaas_config() -> Result<(), ConfigError> {
    let settings = parse(&[
        ("security.protocol", "SASL_PLAINTEXT"),
        ("sasl.mechanism", "SCRAM-SHA-512"),
        (
            "sasl.jaas.config",
            "org.apache.kafka.common.security.scram.ScramLoginModule required \
             username=\"alice\" password=\"s3cret\";",
        ),
    ])?;

    assert_eq!(
        Security::default().sasl(Sasl::new(SaslMechanism::ScramSha512, "alice", "s3cret")),
        settings.security
    );
    Ok(())
}

/// A quoted value of `sasl.jaas.config` keeps white space, and reads `\\` as a backslash and
/// `\"` as a double quote.
#[test]
fn escaped_jaas_values_are_read_as_set() -> Result<(), ConfigError> {
    for (value, quoted) in [
        (r"a\nb", r"a\\nb"),
        (r"abc\", r"abc\\"),
        ("a\"b", r#"a\"b"#),
        ("a b", "a b"),
    ] {
        let settings = parse(&[
            ("security.protocol", "SASL_PLAINTEXT"),
            ("sasl.mechanism", "PLAIN"),
            (
                "sasl.jaas.config",
                &format!("M required username=\"{quoted}\" password=\"{quoted}\";"),
            ),
        ])?;
        assert_eq!(
            Security::default().sasl(Sasl::new(SaslMechanism::Plain, value, value)),
            settings.security,
            "{value}"
        );
    }
    Ok(())
}

fn option(jaas: &str, name: &str) -> Option<String> {
    jaas_options(jaas).ok()?.remove(name)
}

/// The JAAS options are read as Kafka's `StreamTokenizer` reads them: quoted and bare values,
/// a value that holds the name of another option, in either order, escapes and comments.
#[test]
fn jaas_options_read_whole_tokens() {
    let jaas = "PlainLoginModule required myusername=\"x\" username = bob password=\"p w\";";
    assert_eq!(Some("bob".to_owned()), option(jaas, "username"));
    assert_eq!(Some("p w".to_owned()), option(jaas, "password"));
    assert_eq!(None, option(jaas, "token"));

    for jaas in [
        "M required password=\"x username=eve\" username=\"alice\";",
        "M required username=\"alice\" password=\"x username=eve\";",
    ] {
        assert_eq!(Some("alice".to_owned()), option(jaas, "username"), "{jaas}");
        assert_eq!(
            Some("x username=eve".to_owned()),
            option(jaas, "password"),
            "{jaas}"
        );
    }

    let escaped = r#"M required username="a" password="p\"q\\r";"#;
    assert_eq!(Some(r#"p"q\r"#.to_owned()), option(escaped, "password"));

    let commented = "M /* a comment */ required // to the end of the line\n username=\"a\";";
    assert_eq!(Some("a".to_owned()), option(commented, "username"));

    // Java reads up to three octal digits, and two after a first digit above 3.
    let octal = r#"M required username="a\040b" password="\1010\477";"#;
    assert_eq!(Some("a b".to_owned()), option(octal, "username"));
    assert_eq!(Some("A0'7".to_owned()), option(octal, "password"));

    let trailing = "M required username=\"a\"; // the end\n /* of the entry */ ";
    assert_eq!(Some("a".to_owned()), option(trailing, "username"));
}

/// A JAAS configuration that Kafka refuses is refused, and the error holds no value of it.
#[test]
fn malformed_jaas_config_is_refused_without_its_values() {
    for jaas in [
        "",
        "M",
        "M sometimes username=\"a\";",
        "M required username=\"a\"",
        "M required username;",
        "M required password=\"never closed;",
        "M required username=\"a\" password=\"pa\"never\"word\";",
        "M required username=a password=hunter2 never;",
        // A complete first entry, followed by a second entry or a stray token.
        "M required username=\"a\" password=\"b\"; N required password=\"never\";",
        "M required username=\"a\" password=\"b\"; never",
    ] {
        let refused = parse(&[
            ("security.protocol", "SASL_PLAINTEXT"),
            ("sasl.mechanism", "PLAIN"),
            ("sasl.jaas.config", jaas),
        ]);
        assert_matches!(
            refused,
            Err(ConfigError::InvalidValue { ref key, ref value, ref reason })
                if key == "sasl.jaas.config" && value == "[hidden]" && !reason.contains("never"),
            "{jaas}"
        );
    }
}

/// An explicitly blank trust or key store setting is refused, rather than read as absent,
/// which would trust the system's certificates in place of a private authority.
#[test]
fn blank_store_settings_are_refused() {
    let ssl = ("security.protocol", "SASL_SSL");
    for key in [
        "ssl.truststore.location",
        "ssl.truststore.certificates",
        "ssl.keystore.location",
        "ssl.keystore.certificate.chain",
        "ssl.keystore.key",
    ] {
        assert_eq!(
            key,
            invalid_key(&[ssl, ("ssl.truststore.type", "PEM"), (key, "  ")])
        );
    }
}

/// With `reconnect.backoff.ms` and without `reconnect.backoff.max.ms`, the backoff stays at
/// `reconnect.backoff.ms`, as Kafka's post-processing of its configuration does.
#[test]
fn reconnect_backoff_alone_turns_the_exponential_backoff_off() -> Result<(), ConfigError> {
    let settings = parse(&[("reconnect.backoff.ms", "5000")])?;
    assert_eq!(Duration::from_secs(5), settings.consumer.reconnect_backoff);
    assert_eq!(
        Duration::from_secs(5),
        settings.consumer.reconnect_backoff_max
    );

    let settings = parse(&[("reconnect.backoff.max.ms", "5000")])?;
    assert_eq!(
        Duration::from_millis(50),
        settings.consumer.reconnect_backoff
    );
    assert_eq!(
        Duration::from_secs(5),
        settings.consumer.reconnect_backoff_max
    );
    Ok(())
}

/// A bootstrap address with credentials is refused, and the error leaves the address out.
#[test]
fn bootstrap_address_with_credentials_is_refused() {
    let refused = Settings::parse([(
        "bootstrap.servers".to_owned(),
        "a:1, user:secret@b:2".to_owned(),
    )]);
    assert_matches!(
        refused,
        Err(ConfigError::InvalidValue { ref value, ref reason, .. })
            if !value.contains("secret") && !reason.contains("secret")
    );
}

/// A rack is refused, because the client fetches only from partition leaders.
#[test]
fn client_rack_is_refused() {
    assert_eq!("client.rack", invalid_key(&[("client.rack", "rack-1")]));
    assert!(parse(&[("client.rack", "")]).is_ok());
}

fn pem_certificate() -> Result<(String, String), rcgen::Error> {
    let CertifiedKey { cert, signing_key } =
        generate_simple_self_signed(vec!["localhost".to_owned()])?;
    Ok((cert.pem(), signing_key.serialize_pem()))
}

#[test]
fn tls_reads_pem_stores() -> Result<(), Box<dyn std::error::Error>> {
    let (certificate, key) = pem_certificate()?;

    let settings = parse(&[
        ("security.protocol", "SSL"),
        ("ssl.truststore.type", "PEM"),
        ("ssl.truststore.certificates", &certificate),
        ("ssl.keystore.type", "PEM"),
        ("ssl.keystore.certificate.chain", &certificate),
        ("ssl.keystore.key", &key),
        ("ssl.endpoint.identification.algorithm", ""),
    ])?;
    assert!(settings.security.tls_config().is_some());
    assert!(settings.security.sasl_config().is_none());
    Ok(())
}

#[test]
fn tls_refuses_what_it_can_not_read() -> Result<(), Box<dyn std::error::Error>> {
    let (certificate, key) = pem_certificate()?;
    let ssl = ("security.protocol", "SSL");

    assert_eq!(
        "ssl.truststore.type",
        invalid_key(&[ssl, ("ssl.truststore.location", "/no/such/file.jks")])
    );
    assert_eq!(
        "ssl.truststore.location",
        invalid_key(&[
            ssl,
            ("ssl.truststore.type", "PEM"),
            ("ssl.truststore.location", "/no/such/file.pem"),
        ])
    );
    assert_eq!(
        "ssl.truststore.certificates",
        invalid_key(&[
            ssl,
            ("ssl.truststore.type", "PEM"),
            ("ssl.truststore.certificates", "not a certificate"),
        ])
    );
    assert_eq!(
        "ssl.keystore.location",
        invalid_key(&[
            ssl,
            ("ssl.keystore.type", "PEM"),
            ("ssl.keystore.certificate.chain", &certificate),
        ])
    );
    assert_eq!(
        "ssl.key.password",
        invalid_key(&[
            ssl,
            ("ssl.keystore.type", "PEM"),
            ("ssl.keystore.certificate.chain", &certificate),
            ("ssl.keystore.key", &key),
            ("ssl.key.password", "secret"),
        ])
    );
    assert_eq!(
        "ssl.endpoint.identification.algorithm",
        invalid_key(&[ssl, ("ssl.endpoint.identification.algorithm", "http")])
    );
    Ok(())
}

#[test]
fn an_encrypted_keystore_key_is_refused_as_encrypted() -> Result<(), rcgen::Error> {
    let (certificate, _) = pem_certificate()?;

    let error = parse(&[
        ("security.protocol", "SSL"),
        ("ssl.keystore.type", "PEM"),
        ("ssl.keystore.certificate.chain", &certificate),
        (
            "ssl.keystore.key",
            "-----BEGIN ENCRYPTED PRIVATE KEY-----\nMIIB\n-----END ENCRYPTED PRIVATE KEY-----\n",
        ),
    ])
    .expect_err("the consumer takes no key passphrase");

    assert_eq!(
        "Invalid value [hidden] for configuration ssl.keystore.key: the client \
            supports only private keys that are not encrypted",
        error.to_string()
    );
    Ok(())
}

/// The unencrypted key matches the certificate, so the settings would be valid if the consumer
/// used it and skipped the encrypted one.
#[test]
fn a_keystore_key_with_an_encrypted_key_after_the_unencrypted_one_is_refused()
-> Result<(), rcgen::Error> {
    let (certificate, key) = pem_certificate()?;
    let mixed = format!(
        "{key}-----BEGIN ENCRYPTED PRIVATE KEY-----\nMIIB\n-----END ENCRYPTED PRIVATE KEY-----\n"
    );

    assert_eq!(
        "ssl.keystore.key",
        invalid_key(&[
            ("security.protocol", "SSL"),
            ("ssl.keystore.type", "PEM"),
            ("ssl.keystore.certificate.chain", &certificate),
            ("ssl.keystore.key", &mixed),
        ])
    );
    Ok(())
}

#[test]
fn plaintext_ignores_tls_settings() -> Result<(), ConfigError> {
    let settings = parse(&[("ssl.truststore.location", "/no/such/file.jks")])?;
    assert!(settings.security.tls_config().is_none());
    Ok(())
}
