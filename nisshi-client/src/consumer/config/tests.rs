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

#[test]
fn defaults_are_kafkas() -> Result<(), ConfigError> {
    let settings = parse(&[("group.id", "g")])?;
    let expected = ConsumerConfig::new(Some("g".into()));

    assert_eq!(expected, settings.consumer);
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
        ("client.rack", "rack-1"),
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
    assert_eq!("rack-1", consumer.client_rack);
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

#[test]
fn jaas_option_reads_quoted_and_bare_values() {
    let jaas = "PlainLoginModule required myusername=\"x\" username = bob password=\"p w\";";
    assert_eq!(Some("bob".to_owned()), jaas_option(jaas, "username"));
    assert_eq!(Some("p w".to_owned()), jaas_option(jaas, "password"));
    assert_eq!(None, jaas_option(jaas, "token"));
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
        "ssl.truststore",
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
fn plaintext_ignores_tls_settings() -> Result<(), ConfigError> {
    let settings = parse(&[("ssl.truststore.location", "/no/such/file.jks")])?;
    assert!(settings.security.tls_config().is_none());
    Ok(())
}
