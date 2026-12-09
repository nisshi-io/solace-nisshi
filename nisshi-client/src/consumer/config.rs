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

//! The configuration of a [`Consumer`][`super::Consumer`], from a map of Kafka's consumer
//! configuration keys, checked as Kafka's [`ConsumerConfig`] checks them.
//!
//! [`ConsumerConfig`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L388-L668

use std::{
    collections::BTreeMap,
    fs,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use nisshi_sans_io::{
    IsolationLevel,
    consumer::{
        Assignor,
        classic::{ConsumerConfig, OffsetResetStrategy},
    },
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _};
use tracing::warn;
use url::Url;

use crate::{Sasl, SaslMechanism, Security, Tls, TlsOptions};

/// Why a consumer refused its configuration: Kafka's `ConfigException`.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// The value of `key` can't be used. The message is the one that Kafka's `ConfigException`
    /// gives.
    #[error("Invalid value {value} for configuration {key}: {reason}")]
    InvalidValue {
        key: String,
        value: String,
        reason: String,
    },
    /// `key` has no default, and the map does not set it.
    #[error("Missing required configuration \"{0}\" which has no default value.")]
    Missing(&'static str),
}

/// What a consumer is built from: where it connects, how it secures its connections, and the
/// configuration of its sans-io consumer.
#[derive(Clone, Debug)]
pub(super) struct Settings {
    pub(super) bootstrap: Vec<Url>,
    pub(super) client_id: String,
    pub(super) security: Security,
    pub(super) consumer: ConsumerConfig,
    /// `socket.connection.setup.timeout.ms`.
    pub(super) setup_timeout: Duration,
    /// `socket.connection.setup.timeout.max.ms`.
    pub(super) setup_timeout_max: Duration,
}

/// The sequence that numbers the generated `client.id` of each consumer in the process, as
/// Kafka's [`CONSUMER_CLIENT_ID_SEQUENCE`] does.
///
/// [`CONSUMER_CLIENT_ID_SEQUENCE`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L386
static CLIENT_ID_SEQUENCE: AtomicU64 = AtomicU64::new(1);

/// Kafka's class names of its classic assignors, with the assignor of each.
const ASSIGNOR_CLASSES: [(&str, Assignor); 4] = [
    (
        "org.apache.kafka.clients.consumer.RangeAssignor",
        Assignor::Range,
    ),
    (
        "org.apache.kafka.clients.consumer.RoundRobinAssignor",
        Assignor::RoundRobin,
    ),
    (
        "org.apache.kafka.clients.consumer.StickyAssignor",
        Assignor::Sticky,
    ),
    (
        "org.apache.kafka.clients.consumer.CooperativeStickyAssignor",
        Assignor::CooperativeSticky,
    ),
];

/// The longest group instance id, as Kafka's [`Topic`] limits a name.
///
/// [`Topic`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/internals/Topic.java#L50-L63
const MAX_GROUP_INSTANCE_ID_LENGTH: usize = 249;

impl Settings {
    /// Returns the settings of `entries`, keyed by Kafka's configuration keys.
    ///
    /// Trims each value before it parses it, as Kafka's `ConfigDef` does. Logs each key that it
    /// does not use, and ignores it, as Kafka does.
    pub(super) fn parse(
        entries: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Self, ConfigError> {
        let mut entries = Entries(
            entries
                .into_iter()
                .map(|(key, value)| (key, value.trim().to_owned()))
                .collect(),
        );

        let bootstrap = entries.bootstrap()?;
        let group_id = entries.take("group.id").filter(|group| !group.is_empty());
        let mut consumer = ConsumerConfig::new(group_id.clone());

        let group_instance_id = entries.group_instance_id()?;
        consumer.member.group_instance_id = group_instance_id.clone();

        if let Some(enable) = entries.boolean("enable.auto.commit")? {
            consumer.enable_auto_commit = enable;
        }
        if let Some(interval) = entries.millis_i32("auto.commit.interval.ms", 0)? {
            consumer.auto_commit_interval = interval;
        }
        if let Some(reset) = entries.one_of("auto.offset.reset", &["latest", "earliest", "none"])? {
            consumer.auto_offset_reset = match reset {
                "earliest" => Some(OffsetResetStrategy::Earliest),
                "latest" => Some(OffsetResetStrategy::Latest),
                _ => None,
            };
        }
        if let Some(records) = entries.int("max.poll.records", 1)? {
            consumer.max_poll_records = usize::try_from(records).unwrap_or(usize::MAX);
        }
        if let Some(level) =
            entries.one_of("isolation.level", &["read_committed", "read_uncommitted"])?
        {
            consumer.isolation_level = if level == "read_committed" {
                IsolationLevel::ReadCommitted
            } else {
                IsolationLevel::ReadUncommitted
            };
        }

        let member = &mut consumer.member;
        for (key, minimum, setting) in [
            ("session.timeout.ms", i32::MIN, &mut member.session_timeout),
            (
                "heartbeat.interval.ms",
                i32::MIN,
                &mut member.heartbeat_interval,
            ),
            ("max.poll.interval.ms", 1, &mut member.max_poll_interval),
            ("request.timeout.ms", 0, &mut member.request_timeout),
        ] {
            if let Some(duration) = entries.millis_i32(key, minimum)? {
                *setting = duration;
            }
        }
        for (key, setting) in [
            ("retry.backoff.ms", &mut member.retry_backoff),
            ("retry.backoff.max.ms", &mut member.retry_backoff_max),
        ] {
            if let Some(duration) = entries.millis_i64(key)? {
                *setting = duration;
            }
        }
        if let Some(assignors) = entries.assignors()? {
            member.assignors = assignors;
        }
        if let Some(allow) = entries.boolean("allow.auto.create.topics")? {
            member.allow_auto_create_topics = allow;
        }

        for (key, setting) in [
            ("fetch.min.bytes", &mut consumer.fetch_min_bytes),
            ("fetch.max.bytes", &mut consumer.fetch_max_bytes),
            (
                "max.partition.fetch.bytes",
                &mut consumer.max_partition_fetch_bytes,
            ),
        ] {
            if let Some(bytes) = entries.int(key, 0)? {
                *setting = bytes;
            }
        }
        for (key, setting) in [
            ("fetch.max.wait.ms", &mut consumer.fetch_max_wait),
            ("default.api.timeout.ms", &mut consumer.default_api_timeout),
        ] {
            if let Some(duration) = entries.millis_i32(key, 0)? {
                *setting = duration;
            }
        }
        for (key, setting) in [
            ("metadata.max.age.ms", &mut consumer.metadata_max_age),
            ("reconnect.backoff.ms", &mut consumer.reconnect_backoff),
            (
                "reconnect.backoff.max.ms",
                &mut consumer.reconnect_backoff_max,
            ),
        ] {
            if let Some(duration) = entries.millis_i64(key)? {
                *setting = duration;
            }
        }
        if let Some(check) = entries.boolean("check.crcs")? {
            consumer.check_crcs = check;
        }
        if let Some(rack) = entries.take("client.rack") {
            consumer.client_rack = rack;
        }

        let client_id = entries
            .take("client.id")
            .filter(|client_id| !client_id.is_empty())
            .unwrap_or_else(|| generated_client_id(group_id.as_deref(), group_instance_id));

        let security = entries.security()?;

        let setup_timeout = entries
            .millis_i64("socket.connection.setup.timeout.ms")?
            .unwrap_or(Duration::from_secs(10));
        let setup_timeout_max = entries
            .millis_i64("socket.connection.setup.timeout.max.ms")?
            .unwrap_or(Duration::from_secs(30));

        if !entries.0.is_empty() {
            warn!(
                keys = ?entries.0.keys().collect::<Vec<_>>(),
                "these configurations were supplied but are not used"
            );
        }

        Ok(Self {
            bootstrap,
            client_id,
            security,
            consumer,
            setup_timeout,
            setup_timeout_max,
        })
    }
}

/// Returns the `client.id` that Kafka's [`maybeOverrideClientId`] gives a consumer without
/// one: `consumer-<group.id>-<group.instance.id>`, with the next number of the sequence in place
/// of a missing instance id, and `null` in place of a missing group id.
///
/// [`maybeOverrideClientId`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L681-L693
fn generated_client_id(group_id: Option<&str>, group_instance_id: Option<String>) -> String {
    let instance = group_instance_id.unwrap_or_else(|| {
        CLIENT_ID_SEQUENCE
            .fetch_add(1, Ordering::Relaxed)
            .to_string()
    });
    format!("consumer-{}-{instance}", group_id.unwrap_or("null"))
}

/// The entries of a configuration map that the parse has not used yet.
struct Entries(BTreeMap<String, String>);

impl Entries {
    fn take(&mut self, key: &str) -> Option<String> {
        self.0.remove(key)
    }

    fn take_nonempty(&mut self, key: &str) -> Option<String> {
        self.take(key).filter(|value| !value.is_empty())
    }

    fn boolean(&mut self, key: &str) -> Result<Option<bool>, ConfigError> {
        self.take(key)
            .map(|value| {
                if value.eq_ignore_ascii_case("true") {
                    Ok(true)
                } else if value.eq_ignore_ascii_case("false") {
                    Ok(false)
                } else {
                    Err(invalid(
                        key,
                        value,
                        "Expected value to be either true or false",
                    ))
                }
            })
            .transpose()
    }

    /// Returns the value of `key` as Kafka's `INT`, of at least `minimum`.
    fn int(&mut self, key: &str, minimum: i32) -> Result<Option<i32>, ConfigError> {
        self.take(key)
            .map(|value| match value.parse::<i32>() {
                Ok(parsed) if parsed >= minimum => Ok(parsed),
                Ok(_) => Err(invalid(
                    key,
                    value,
                    &format!("Value must be at least {minimum}"),
                )),
                Err(_) => Err(invalid(key, value, "Not a number of type INT")),
            })
            .transpose()
    }

    /// Returns the milliseconds of `key`, as Kafka's `INT` of at least `minimum`. A negative
    /// value, which only a key without a minimum accepts, is refused, because a duration
    /// can't be negative.
    fn millis_i32(&mut self, key: &str, minimum: i32) -> Result<Option<Duration>, ConfigError> {
        let Some(value) = self.0.get(key).cloned() else {
            return Ok(None);
        };

        self.int(key, minimum)?
            .map(|millis| {
                u64::try_from(millis)
                    .map(Duration::from_millis)
                    .map_err(|_| invalid(key, value.clone(), "Value must be at least 0"))
            })
            .transpose()
    }

    /// Returns the milliseconds of `key`, as Kafka's `LONG` of at least 0.
    fn millis_i64(&mut self, key: &str) -> Result<Option<Duration>, ConfigError> {
        self.take(key)
            .map(|value| match value.parse::<i64>() {
                Ok(parsed) => u64::try_from(parsed)
                    .map(Duration::from_millis)
                    .map_err(|_| invalid(key, value, "Value must be at least 0")),
                Err(_) => Err(invalid(key, value, "Not a number of type LONG")),
            })
            .transpose()
    }

    /// Returns the value of `key` when it is one of `allowed`, which Kafka compares with case.
    fn one_of(
        &mut self,
        key: &str,
        allowed: &[&'static str],
    ) -> Result<Option<&'static str>, ConfigError> {
        self.take(key)
            .map(|value| {
                allowed
                    .iter()
                    .find(|allowed| **allowed == value)
                    .copied()
                    .ok_or_else(|| {
                        let reason = format!("String must be one of: {}", allowed.join(", "));
                        invalid(key, value, &reason)
                    })
            })
            .transpose()
    }

    /// Returns `bootstrap.servers`, each as a `tcp://` URL, as Kafka's
    /// [`parseAndValidateAddresses`] reads it: a `host:port` list, in which each entry may
    /// start with a scheme, and an empty entry is skipped.
    ///
    /// [`parseAndValidateAddresses`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/ClientUtils.java#L66-L106
    fn bootstrap(&mut self) -> Result<Vec<Url>, ConfigError> {
        const KEY: &str = "bootstrap.servers";

        let value = self.take(KEY).ok_or(ConfigError::Missing(KEY))?;
        let mut urls = Vec::new();

        for address in value.split(',').map(str::trim) {
            if address.is_empty() {
                continue;
            }

            let host_port = address
                .split_once("://")
                .map_or(address, |(_scheme, rest)| rest);

            let url = host_port
                .rsplit_once(':')
                .filter(|(host, port)| !host.is_empty() && port.parse::<u16>().is_ok())
                .and_then(|_| Url::parse(&format!("tcp://{host_port}")).ok())
                .filter(|url| url.host().is_some() && url.port().is_some())
                .ok_or_else(|| ConfigError::InvalidValue {
                    key: KEY.into(),
                    value: value.clone(),
                    reason: format!("Invalid url in {KEY}: {address}"),
                })?;
            urls.push(url);
        }

        if urls.is_empty() {
            return Err(invalid(
                KEY,
                value,
                &format!("No resolvable bootstrap urls given in {KEY}"),
            ));
        }
        Ok(urls)
    }

    /// Returns `group.instance.id`, which must be a valid name, as Kafka's
    /// [`validateGroupInstanceId`] checks it.
    ///
    /// [`validateGroupInstanceId`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/requests/JoinGroupRequest.java#L67-L71
    fn group_instance_id(&mut self) -> Result<Option<String>, ConfigError> {
        const KEY: &str = "group.instance.id";

        let Some(id) = self.take(KEY) else {
            return Ok(None);
        };

        let reason = if id.is_empty() {
            Some("the empty string is not allowed".to_owned())
        } else if id == "." || id == ".." {
            Some(format!("'{id}' is not allowed"))
        } else if id.len() > MAX_GROUP_INSTANCE_ID_LENGTH {
            Some(format!(
                "the length of '{id}' is longer than the max allowed length \
                 {MAX_GROUP_INSTANCE_ID_LENGTH}"
            ))
        } else if !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        {
            Some(format!(
                "'{id}' contains one or more characters other than ASCII alphanumerics, '.', '_' \
                 and '-'"
            ))
        } else {
            None
        };

        match reason {
            Some(reason) => Err(invalid(
                KEY,
                id,
                &format!("Group instance id is invalid: {reason}"),
            )),
            None => Ok(Some(id)),
        }
    }

    /// Returns `partition.assignment.strategy`: Kafka's class names of its classic assignors,
    /// or their short names.
    fn assignors(&mut self) -> Result<Option<Vec<Assignor>>, ConfigError> {
        const KEY: &str = "partition.assignment.strategy";

        let Some(value) = self.take(KEY) else {
            return Ok(None);
        };

        value
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(|name| {
                ASSIGNOR_CLASSES
                    .iter()
                    .find(|(class, assignor)| *class == name || assignor.as_ref() == name)
                    .map(|(_, assignor)| *assignor)
                    .ok_or_else(|| {
                        invalid(KEY, value.clone(), &format!("Class {name} cannot be found"))
                    })
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    /// Returns the security of the connections: Kafka's `security.protocol`, with its SASL and
    /// TLS settings.
    ///
    /// The client supports the SASL mechanisms `PLAIN`, `SCRAM-SHA-256` and `SCRAM-SHA-512`, and
    /// PEM trust and key stores. A SASL login takes its user name and password from the
    /// `username` and `password` options of `sasl.jaas.config`.
    fn security(&mut self) -> Result<Security, ConfigError> {
        const PROTOCOL: &str = "security.protocol";

        let protocol = self
            .take(PROTOCOL)
            .unwrap_or_else(|| "PLAINTEXT".into())
            .to_ascii_uppercase();

        let (tls, sasl) = match protocol.as_str() {
            "PLAINTEXT" => (false, false),
            "SSL" => (true, false),
            "SASL_PLAINTEXT" => (false, true),
            "SASL_SSL" => (true, true),
            _ => {
                return Err(invalid(
                    PROTOCOL,
                    protocol,
                    "String must be one of: PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL",
                ));
            }
        };

        let mut security = Security::default();
        if tls {
            security = security.tls(self.tls()?);
        }
        if sasl {
            security = security.sasl(self.sasl()?);
        }
        Ok(security)
    }

    fn sasl(&mut self) -> Result<Sasl, ConfigError> {
        const MECHANISM: &str = "sasl.mechanism";
        const JAAS: &str = "sasl.jaas.config";

        // Kafka's default mechanism is GSSAPI, which this client does not support.
        let mechanism = self.take(MECHANISM).unwrap_or_else(|| "GSSAPI".into());
        let mechanism = match mechanism.as_str() {
            "PLAIN" => SaslMechanism::Plain,
            "SCRAM-SHA-256" => SaslMechanism::ScramSha256,
            "SCRAM-SHA-512" => SaslMechanism::ScramSha512,
            _ => {
                return Err(invalid(
                    MECHANISM,
                    mechanism,
                    "the client supports PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512",
                ));
            }
        };

        let jaas = self.take(JAAS).ok_or(ConfigError::Missing(JAAS))?;
        let option = |name| {
            jaas_option(&jaas, name).ok_or_else(|| ConfigError::InvalidValue {
                key: JAAS.into(),
                value: "[hidden]".into(),
                reason: format!("the login module has no {name} option"),
            })
        };

        Ok(Sasl::new(
            mechanism,
            option("username")?,
            option("password")?,
        ))
    }

    fn tls(&mut self) -> Result<Tls, ConfigError> {
        let mut options = TlsOptions::default();

        match self
            .take("ssl.endpoint.identification.algorithm")
            .as_deref()
        {
            None | Some("https") => {}
            Some("") => options.verify_hostname = false,
            Some(other) => {
                return Err(invalid(
                    "ssl.endpoint.identification.algorithm",
                    other.into(),
                    "the client supports https, or an empty value to turn the check off",
                ));
            }
        }

        if let Some(pem) = self.truststore()? {
            options.ca_certificates = certificates("ssl.truststore", &pem)?;
        }

        if self.take_nonempty("ssl.key.password").is_some() {
            return Err(ConfigError::InvalidValue {
                key: "ssl.key.password".into(),
                value: "[hidden]".into(),
                reason: "the client supports only private keys that are not encrypted".into(),
            });
        }

        options.client_identity = self.keystore()?;

        Tls::new(options).map_err(|error| ConfigError::InvalidValue {
            key: "security.protocol".into(),
            value: "SSL".into(),
            reason: error.to_string(),
        })
    }

    /// Returns the PEM text of the trust store: the file at `ssl.truststore.location`, or
    /// `ssl.truststore.certificates`.
    fn truststore(&mut self) -> Result<Option<String>, ConfigError> {
        const LOCATION: &str = "ssl.truststore.location";

        let store_type = self.take_nonempty("ssl.truststore.type");
        let location = self.take_nonempty(LOCATION);
        let certificates = self.take_nonempty("ssl.truststore.certificates");

        if location.is_none() && certificates.is_none() {
            return Ok(None);
        }
        ensure_pem("ssl.truststore.type", store_type)?;

        match (location, certificates) {
            (Some(location), Some(_)) => Err(invalid(
                LOCATION,
                location,
                "set either ssl.truststore.location or ssl.truststore.certificates",
            )),
            (Some(location), None) => read_store(LOCATION, location).map(Some),
            (None, certificates) => Ok(certificates),
        }
    }

    /// Returns the certificate chain and private key of the key store: the file at
    /// `ssl.keystore.location`, which holds both, or `ssl.keystore.certificate.chain` and
    /// `ssl.keystore.key`.
    fn keystore(
        &mut self,
    ) -> Result<Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>, ConfigError> {
        const LOCATION: &str = "ssl.keystore.location";
        const CHAIN: &str = "ssl.keystore.certificate.chain";
        const KEY: &str = "ssl.keystore.key";

        let store_type = self.take_nonempty("ssl.keystore.type");
        let location = self.take_nonempty(LOCATION);
        let chain = self.take_nonempty(CHAIN);
        let key = self.take_nonempty(KEY);

        if location.is_none() && chain.is_none() && key.is_none() {
            return Ok(None);
        }
        ensure_pem("ssl.keystore.type", store_type)?;

        let (chain, key) = match (location, chain, key) {
            (Some(location), None, None) => {
                let pem = read_store(LOCATION, location)?;
                ((LOCATION, pem.clone()), (LOCATION, pem))
            }
            (None, Some(chain), Some(key)) => ((CHAIN, chain), (KEY, key)),
            (location, _, _) => {
                return Err(invalid(
                    LOCATION,
                    location.unwrap_or_default(),
                    "set either ssl.keystore.location, or both ssl.keystore.certificate.chain \
                     and ssl.keystore.key",
                ));
            }
        };

        Ok(Some((
            certificates(chain.0, &chain.1)?,
            private_key(key.0, &key.1)?,
        )))
    }
}

/// Returns `Ok` for a store of the type `PEM`, the only type that the client reads. Kafka's
/// default type is `JKS`.
fn ensure_pem(key: &str, store_type: Option<String>) -> Result<(), ConfigError> {
    match store_type {
        Some(store_type) if store_type.eq_ignore_ascii_case("PEM") => Ok(()),
        other => Err(invalid(
            key,
            other.unwrap_or_else(|| "JKS".into()),
            "the client reads only PEM stores",
        )),
    }
}

fn read_store(key: &str, location: String) -> Result<String, ConfigError> {
    fs::read_to_string(&location).map_err(|error| invalid(key, location, &error.to_string()))
}

/// Returns the value of the option `name` in a JAAS login module entry, such as
/// `org.apache.kafka.common.security.plain.PlainLoginModule required username="u" password="p";`.
fn jaas_option(jaas: &str, name: &str) -> Option<String> {
    let mut rest = jaas;

    while let Some(position) = rest.find(name) {
        let preceded_by_space = rest[..position]
            .chars()
            .next_back()
            .is_none_or(char::is_whitespace);
        let after = rest[position + name.len()..].trim_start();

        if preceded_by_space && let Some(value) = after.strip_prefix('=') {
            let value = value.trim_start();
            return match value.strip_prefix('"') {
                Some(quoted) => quoted.split_once('"').map(|(value, _)| value.to_owned()),
                None => value
                    .split(|c: char| c.is_whitespace() || c == ';')
                    .next()
                    .map(str::to_owned),
            };
        }

        rest = &rest[position + name.len()..];
    }

    None
}

fn certificates(key: &str, pem: &str) -> Result<Vec<CertificateDer<'static>>, ConfigError> {
    CertificateDer::pem_slice_iter(pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())
        .and_then(|certificates| {
            if certificates.is_empty() {
                Err("no certificate found".to_owned())
            } else {
                Ok(certificates)
            }
        })
        .map_err(|reason| ConfigError::InvalidValue {
            key: key.into(),
            value: "[PEM]".into(),
            reason,
        })
}

fn private_key(key: &str, pem: &str) -> Result<PrivateKeyDer<'static>, ConfigError> {
    PrivateKeyDer::from_pem_slice(pem.as_bytes()).map_err(|error| ConfigError::InvalidValue {
        key: key.into(),
        value: "[hidden]".into(),
        reason: error.to_string(),
    })
}

fn invalid(key: &str, value: String, reason: &str) -> ConfigError {
    ConfigError::InvalidValue {
        key: key.into(),
        value,
        reason: reason.into(),
    }
}

#[cfg(test)]
mod tests;
