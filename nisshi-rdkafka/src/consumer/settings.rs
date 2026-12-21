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

//! The translation of a [`ClientConfig`][`crate::ClientConfig`] to the configuration keys of
//! Kafka's Java consumer. The [crate documentation][crate#configuration] lists the keys that
//! the translation renames or refuses.

use std::{
    collections::{BTreeMap, HashMap},
    fmt, fs,
};

use crate::{
    config::is_secret,
    error::{KafkaError, KafkaResult},
    types::RDKafkaConfRes,
};

/// librdkafka's keys that mean the same as a key of Kafka's Java consumer, with that key.
const RENAMED: [(&str, &str); 5] = [
    ("auto.commit.enable", "enable.auto.commit"),
    ("fetch.message.max.bytes", "max.partition.fetch.bytes"),
    ("fetch.wait.max.ms", "fetch.max.wait.ms"),
    ("metadata.broker.list", "bootstrap.servers"),
    ("sasl.mechanisms", "sasl.mechanism"),
];

/// librdkafka's keys whose default value is how Kafka's Java consumer behaves, with that
/// value. Any other value has no meaning in the Java consumer.
const JAVA_DEFAULT: [(&str, &str); 3] = [
    ("enable.auto.offset.store", "true"),
    ("enable.partition.eof", "false"),
    ("enable.ssl.certificate.verification", "true"),
];

/// librdkafka's user name and password, from which the translation builds the
/// `sasl.jaas.config` of Kafka's Java consumer.
const SASL_USERNAME: &str = "sasl.username";
const SASL_PASSWORD: &str = "sasl.password";

/// librdkafka's TLS keys that the translation turns into the PEM trust and key stores of Kafka's
/// Java consumer.
const SSL_CA_LOCATION: &str = "ssl.ca.location";
const SSL_CA_PEM: &str = "ssl.ca.pem";
const SSL_CERTIFICATE_LOCATION: &str = "ssl.certificate.location";
const SSL_KEY_LOCATION: &str = "ssl.key.location";
const SSL_CERTIFICATE_PEM: &str = "ssl.certificate.pem";
const SSL_KEY_PEM: &str = "ssl.key.pem";
const TLS_KEYS: [&str; 6] = [
    SSL_CA_LOCATION,
    SSL_CA_PEM,
    SSL_CERTIFICATE_LOCATION,
    SSL_KEY_LOCATION,
    SSL_CERTIFICATE_PEM,
    SSL_KEY_PEM,
];

/// The key of the host name check, which librdkafka turns off with `none` and Kafka's Java
/// consumer with an empty value.
const ENDPOINT_IDENTIFICATION: &str = "ssl.endpoint.identification.algorithm";

/// The consumer keys of librdkafka 2.10.0 that Kafka 3.9.1's Java consumer does not have, other
/// than those of [`RENAMED`], [`JAVA_DEFAULT`], [`TLS_KEYS`], [`SASL_USERNAME`] and
/// [`SASL_PASSWORD`].
const LIBRDKAFKA_ONLY: &[&str] = &[
    "api.version.fallback.ms",
    "api.version.request",
    "api.version.request.timeout.ms",
    "background_event_cb",
    "broker.address.family",
    "broker.address.ttl",
    "broker.version.fallback",
    "builtin.features",
    "closesocket_cb",
    "connect_cb",
    "consume.callback.max.messages",
    "consume_cb",
    "coordinator.query.interval.ms",
    "debug",
    "default_topic_conf",
    "enable.random.seed",
    "enable.sasl.oauthbearer.unsecure.jwt",
    "enabled_events",
    "error_cb",
    "fetch.error.backoff.ms",
    "fetch.queue.backoff.ms",
    "group.protocol.type",
    "interceptors",
    "internal.termination.signal",
    "log.connection.close",
    "log.queue",
    "log.thread.name",
    "log_cb",
    "log_level",
    "max.in.flight",
    "max.in.flight.requests.per.connection",
    "message.copy.max.bytes",
    "message.max.bytes",
    "oauthbearer_token_refresh_cb",
    "offset.store.method",
    "offset.store.path",
    "offset.store.sync.interval.ms",
    "offset_commit_cb",
    "opaque",
    "open_cb",
    "plugin.library.paths",
    "queued.max.messages.kbytes",
    "queued.min.messages",
    "rebalance_cb",
    "receive.message.max.bytes",
    "reconnect.backoff.jitter.ms",
    "resolve_cb",
    "sasl.kerberos.keytab",
    "sasl.kerberos.principal",
    "sasl.oauthbearer.client.id",
    "sasl.oauthbearer.client.secret",
    "sasl.oauthbearer.config",
    "sasl.oauthbearer.extensions",
    "sasl.oauthbearer.method",
    "sasl.oauthbearer.scope",
    "socket.blocking.max.ms",
    "socket.keepalive.enable",
    "socket.max.fails",
    "socket.nagle.disable",
    "socket.receive.buffer.bytes",
    "socket.send.buffer.bytes",
    "socket.timeout.ms",
    "socket_cb",
    "ssl.ca.certificate.stores",
    "ssl.certificate.verify_cb",
    "ssl.crl.location",
    "ssl.curves.list",
    "ssl.engine.id",
    "ssl.engine.location",
    "ssl.providers",
    "ssl.sigalgs.list",
    "ssl_ca",
    "ssl_certificate",
    "ssl_engine_callback_data",
    "ssl_key",
    "statistics.interval.ms",
    "stats_cb",
    "test.mock.broker.rtt",
    "test.mock.num.brokers",
    "throttle_cb",
    "topic.blacklist",
    "topic.metadata.propagation.max.ms",
    "topic.metadata.refresh.fast.cnt",
    "topic.metadata.refresh.fast.interval.ms",
    "topic.metadata.refresh.interval.ms",
    "topic.metadata.refresh.sparse",
];

/// The key of Kafka's Java consumer to use in place of a refused librdkafka key, where one
/// exists.
const HINTS: [(&str, &str); 9] = [
    (
        "debug",
        "set a tracing filter, such as RUST_LOG=nisshi_client=debug",
    ),
    ("receive.message.max.bytes", "use fetch.max.bytes"),
    (
        "sasl.kerberos.keytab",
        "the consumer supports PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512",
    ),
    (
        "sasl.oauthbearer.config",
        "the consumer supports PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512",
    ),
    ("socket.timeout.ms", "use request.timeout.ms"),
    (
        "statistics.interval.ms",
        "the consumer reports no statistics",
    ),
    (
        "test.mock.broker.rtt",
        "the consumer has no mock cluster; run a broker, such as nisshi with its memory:// engine",
    ),
    (
        "test.mock.num.brokers",
        "the consumer has no mock cluster; run a broker, such as nisshi with its memory:// engine",
    ),
    (
        "topic.metadata.refresh.interval.ms",
        "use metadata.max.age.ms",
    ),
];

/// The Java consumer's key of the number of records that one poll returns.
const MAX_POLL_RECORDS: &str = "max.poll.records";

/// The Java consumer's key of the group protocol.
const GROUP_PROTOCOL: &str = "group.protocol";

/// The Java consumer's key of the assignors.
const ASSIGNMENT_STRATEGY: &str = "partition.assignment.strategy";

/// The value that an error shows in place of a value that it must not show.
const HIDDEN: &str = "[hidden]";

/// The keys and values of Kafka's Java consumer that a configuration means, for
/// `nisshi_client::Consumer::new`. They may hold a password, so the consumer drops them once it
/// is created, and their `Debug` hides each secret value.
#[derive(Clone, Default, PartialEq, Eq)]
pub(crate) struct JavaConfig(BTreeMap<String, String>);

impl JavaConfig {
    pub(crate) fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }

    fn insert(&mut self, key: &str, value: impl Into<String>) {
        _ = self.0.insert(key.to_owned(), value.into());
    }

    fn contains(&self, key: &str) -> bool {
        self.0.contains_key(key)
    }
}

impl IntoIterator for JavaConfig {
    type Item = (String, String);
    type IntoIter = std::collections::btree_map::IntoIter<String, String>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl fmt::Debug for JavaConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map()
            .entries(
                self.0
                    .iter()
                    .map(|(key, value)| (key, if is_secret(key) { HIDDEN } else { value })),
            )
            .finish()
    }
}

/// What a consumer keeps of its configuration after it is created.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ConsumerSettings {
    /// `group.id`, when it is not empty.
    pub(crate) group_id: Option<String>,
    /// Whether every assignor follows the cooperative rebalance protocol, so that the group
    /// rebalances cooperatively.
    pub(crate) cooperative: bool,
}

impl ConsumerSettings {
    /// Returns the configuration of Kafka's Java consumer that `config`, a map of librdkafka's
    /// and Java's keys, means, with the settings that the consumer keeps.
    pub(crate) fn translate(
        config: &HashMap<String, String>,
    ) -> KafkaResult<(JavaConfig, ConsumerSettings)> {
        let mut java = JavaConfig::default();
        let mut keys = config.keys().collect::<Vec<_>>();
        keys.sort();

        for key in keys {
            let value = config.get(key).map(String::as_str).unwrap_or_default();

            if let Some((_, java_key)) = RENAMED.iter().find(|(renamed, _)| *renamed == key) {
                if config.contains_key(*java_key) {
                    return Err(invalid(
                        &format!("set either {key} or {java_key}, which means the same"),
                        key,
                        value,
                    ));
                }
                java.insert(java_key, value);
            } else if let Some((_, default)) = JAVA_DEFAULT.iter().find(|(name, _)| *name == key) {
                if !value.trim().eq_ignore_ascii_case(default) {
                    return Err(invalid(&java_default_refusal(key, default), key, value));
                }
            } else if key == SASL_USERNAME
                || key == SASL_PASSWORD
                || TLS_KEYS.contains(&key.as_str())
            {
                continue;
            } else if LIBRDKAFKA_ONLY.contains(&key.as_str()) {
                let hint = HINTS
                    .iter()
                    .find(|(name, _)| *name == key)
                    .map_or(String::new(), |(_, hint)| format!(": {hint}"));
                return Err(KafkaError::ClientConfig(
                    RDKafkaConfRes::RD_KAFKA_CONF_UNKNOWN,
                    format!("is a librdkafka key that Kafka's Java consumer does not have{hint}"),
                    key.clone(),
                    HIDDEN.to_owned(),
                ));
            } else if key == MAX_POLL_RECORDS {
                return Err(invalid(
                    "each poll returns one message, so the consumer sets max.poll.records to 1",
                    key,
                    value,
                ));
            } else if key == GROUP_PROTOCOL && !value.trim().eq_ignore_ascii_case("classic") {
                return Err(invalid(
                    "the consumer offers only the classic group protocol",
                    key,
                    value,
                ));
            } else if key == ENDPOINT_IDENTIFICATION && value.trim().eq_ignore_ascii_case("none") {
                java.insert(key, "");
            } else {
                java.insert(key, value);
            }
        }

        translate_tls(config, &mut java)?;
        if let Some(jaas) = jaas_config(config, &java)? {
            java.insert("sasl.jaas.config", jaas);
        }
        java.insert(MAX_POLL_RECORDS, "1");

        let settings = ConsumerSettings {
            group_id: java
                .get("group.id")
                .filter(|group_id| !group_id.trim().is_empty())
                .map(str::to_owned),
            cooperative: java.get(ASSIGNMENT_STRATEGY).is_some_and(is_cooperative),
        };
        Ok((java, settings))
    }
}

/// Returns why `key` with a value other than `default` is refused.
fn java_default_refusal(key: &str, default: &str) -> String {
    if key == "enable.ssl.certificate.verification" {
        "the consumer always checks the broker's certificate chain against the trust store; \
         ssl.endpoint.identification.algorithm= (empty) turns off only the check of the host name"
            .to_owned()
    } else {
        format!("Kafka's Java consumer has no such setting, and behaves as {key}={default}")
    }
}

/// Adds the PEM trust and key stores of Kafka's Java consumer that librdkafka's TLS keys of
/// `config` mean. The Java consumer's PEM key store holds the certificate chain and the key in
/// one file, or each inline, so the translation reads librdkafka's two files into the inline
/// keys.
fn translate_tls(config: &HashMap<String, String>, java: &mut JavaConfig) -> KafkaResult<()> {
    let get = |key: &str| config.get(key).map(String::as_str);

    let trust = match (get(SSL_CA_LOCATION), get(SSL_CA_PEM)) {
        (None, None) => None,
        (Some(location), None) => {
            if location == "probe" || fs::metadata(location).is_ok_and(|metadata| metadata.is_dir())
            {
                return Err(invalid(
                    "the consumer reads the CA certificates from one PEM file, not from a \
                     directory or the system's stores; without the key it trusts the system's \
                     certificates",
                    SSL_CA_LOCATION,
                    location,
                ));
            }
            Some(("ssl.truststore.location", location.to_owned()))
        }
        (None, Some(pem)) => Some(("ssl.truststore.certificates", pem.to_owned())),
        (Some(_), Some(_)) => {
            return Err(invalid(
                "set either ssl.ca.location or ssl.ca.pem",
                SSL_CA_LOCATION,
                HIDDEN,
            ));
        }
    };
    if let Some((java_key, value)) = trust {
        set_store(java, java_key, value, "ssl.truststore")?;
    }

    let identity = match (
        get(SSL_CERTIFICATE_LOCATION),
        get(SSL_KEY_LOCATION),
        get(SSL_CERTIFICATE_PEM),
        get(SSL_KEY_PEM),
    ) {
        (None, None, None, None) => None,
        (Some(certificate), Some(key), None, None) => Some((
            read(SSL_CERTIFICATE_LOCATION, certificate)?,
            read(SSL_KEY_LOCATION, key)?,
        )),
        (None, None, Some(certificate), Some(key)) => {
            Some((certificate.to_owned(), key.to_owned()))
        }
        _ => {
            return Err(invalid(
                "set ssl.certificate.location with ssl.key.location, or ssl.certificate.pem with \
                 ssl.key.pem",
                SSL_CERTIFICATE_LOCATION,
                HIDDEN,
            ));
        }
    };
    if let Some((chain, key)) = identity {
        set_store(
            java,
            "ssl.keystore.certificate.chain",
            chain,
            "ssl.keystore",
        )?;
        java.insert("ssl.keystore.key", key);
    }
    Ok(())
}

/// Sets `java_key` of the store `store` to `value`, with the store's type PEM unless the
/// configuration sets it. Refuses a store that the configuration also sets with Java's keys.
fn set_store(java: &mut JavaConfig, java_key: &str, value: String, store: &str) -> KafkaResult<()> {
    let java_keys = ["location", "certificates", "certificate.chain", "key"]
        .map(|suffix| format!("{store}.{suffix}"));
    if let Some(set) = java_keys.iter().find(|key| java.contains(key)) {
        return Err(invalid(
            &format!("set either librdkafka's TLS keys or {set}"),
            set,
            HIDDEN,
        ));
    }

    java.insert(java_key, value);
    let store_type = format!("{store}.type");
    if !java.contains(&store_type) {
        java.insert(&store_type, "PEM");
    }
    Ok(())
}

fn read(key: &str, location: &str) -> KafkaResult<String> {
    fs::read_to_string(location)
        .map_err(|error| invalid(&format!("can't be read: {error}"), key, location))
}

/// Returns whether every assignor of `strategy` follows the cooperative protocol. Among
/// Kafka's classic assignors, only `cooperative-sticky` does, and the Java consumer rebalances
/// cooperatively only when every assignor does.
fn is_cooperative(strategy: &str) -> bool {
    let mut assignors = strategy
        .split(',')
        .map(str::trim)
        .filter(|assignor| !assignor.is_empty())
        .peekable();

    assignors.peek().is_some()
        && assignors.all(|assignor| {
            assignor == "cooperative-sticky"
                || assignor == "org.apache.kafka.clients.consumer.CooperativeStickyAssignor"
        })
}

/// Returns the `sasl.jaas.config` of librdkafka's `sasl.username` and `sasl.password`, for the
/// mechanism of `java`, or `None` when neither is set.
fn jaas_config(config: &HashMap<String, String>, java: &JavaConfig) -> KafkaResult<Option<String>> {
    let (username, password) = match (config.get(SASL_USERNAME), config.get(SASL_PASSWORD)) {
        (None, None) => return Ok(None),
        (Some(username), Some(password)) => (username, password),
        (Some(_), None) | (None, Some(_)) => {
            return Err(invalid(
                "set both sasl.username and sasl.password",
                SASL_USERNAME,
                HIDDEN,
            ));
        }
    };

    if java.contains("sasl.jaas.config") {
        return Err(invalid(
            "set either sasl.username and sasl.password, or sasl.jaas.config",
            SASL_USERNAME,
            HIDDEN,
        ));
    }

    let module = match java.get("sasl.mechanism").map(str::trim) {
        Some("PLAIN") => "org.apache.kafka.common.security.plain.PlainLoginModule",
        Some("SCRAM-SHA-256" | "SCRAM-SHA-512") => {
            "org.apache.kafka.common.security.scram.ScramLoginModule"
        }
        mechanism => {
            return Err(invalid(
                "sasl.username and sasl.password need sasl.mechanism PLAIN, SCRAM-SHA-256 or \
                 SCRAM-SHA-512",
                "sasl.mechanism",
                mechanism.unwrap_or("GSSAPI"),
            ));
        }
    };

    let username = quoted(username);
    let password = quoted(password);
    Ok(Some(format!(
        "{module} required username={username} password={password};"
    )))
}

/// Returns `value` as a quoted value of `sasl.jaas.config`, with each backslash and each double
/// quote escaped. Kafka's [`JaasConfig`] reads a quoted value with Java's `StreamTokenizer`,
/// which reads a backslash as the start of an escape and a double quote as the end of the value.
///
/// [`JaasConfig`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/security/JaasConfig.java#L52-L122
fn quoted(value: &str) -> String {
    let mut quoted = String::with_capacity(value.len() + 2);
    quoted.push('"');
    for c in value.chars() {
        if matches!(c, '\\' | '"') {
            quoted.push('\\');
        }
        quoted.push(c);
    }
    quoted.push('"');
    quoted
}

/// Returns the refusal of `value` of `key`, which shows the value only when the key does not
/// hold a secret.
fn invalid(description: &str, key: &str, value: &str) -> KafkaError {
    KafkaError::ClientConfig(
        RDKafkaConfRes::RD_KAFKA_CONF_INVALID,
        description.to_owned(),
        key.to_owned(),
        if is_secret(key) { HIDDEN } else { value }.to_owned(),
    )
}

#[cfg(test)]
mod tests;
