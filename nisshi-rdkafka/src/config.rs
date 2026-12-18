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

//! The configuration of a client, as rust-rdkafka's `rdkafka::config` offers it.

use std::{collections::HashMap, fmt};

use crate::{client::ClientContext, error::KafkaResult};

/// The level of a log line, with librdkafka's names and numbers.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum RDKafkaLogLevel {
    Emerg = 0,
    Alert = 1,
    Critical = 2,
    Error = 3,
    Warning = 4,
    Notice = 5,
    Info = 6,
    Debug = 7,
}

/// The configuration of a client: a map of configuration keys to values.
///
/// [`ClientConfig::create`] reads the keys of Kafka's Java consumer, and renames or refuses
/// the keys that only librdkafka has. Its `Debug` hides each value that may hold a secret.
#[derive(Clone)]
pub struct ClientConfig {
    conf_map: HashMap<String, String>,
    /// The log level of the client. The consumer logs with `tracing`, whose subscriber
    /// filters the lines, so this level has no effect.
    pub log_level: RDKafkaLogLevel,
}

impl fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut keys = self.conf_map.keys().collect::<Vec<_>>();
        keys.sort();
        let conf_map = keys
            .into_iter()
            .map(|key| {
                let value = if is_secret(key) {
                    "[hidden]"
                } else {
                    self.conf_map.get(key).map_or("", String::as_str)
                };
                (key, value)
            })
            .collect::<Vec<_>>();

        f.debug_struct("ClientConfig")
            .field("conf_map", &conf_map)
            .field("log_level", &self.log_level)
            .finish()
    }
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ClientConfig {
    /// Returns an empty configuration.
    pub fn new() -> Self {
        Self {
            conf_map: HashMap::new(),
            log_level: RDKafkaLogLevel::Info,
        }
    }

    /// Returns the map of keys to values.
    pub fn config_map(&self) -> &HashMap<String, String> {
        &self.conf_map
    }

    /// Returns the value of `key`, as set by [`ClientConfig::set`].
    pub fn get(&self, key: &str) -> Option<&str> {
        self.conf_map.get(key).map(String::as_str)
    }

    /// Sets `key` to `value`, in place of an earlier value.
    pub fn set<K, V>(&mut self, key: K, value: V) -> &mut Self
    where
        K: Into<String>,
        V: Into<String>,
    {
        _ = self.conf_map.insert(key.into(), value.into());
        self
    }

    /// Removes `key`.
    pub fn remove<'a>(&'a mut self, key: &str) -> &'a mut Self {
        _ = self.conf_map.remove(key);
        self
    }

    /// Sets [`ClientConfig::log_level`].
    pub fn set_log_level(&mut self, log_level: RDKafkaLogLevel) -> &mut Self {
        self.log_level = log_level;
        self
    }

    /// Returns a consumer or another client of this configuration.
    pub fn create<T: FromClientConfig>(&self) -> KafkaResult<T> {
        T::from_config(self)
    }

    /// Returns a consumer or another client of this configuration, with `context`.
    pub fn create_with_context<C, T>(&self, context: C) -> KafkaResult<T>
    where
        C: ClientContext,
        T: FromClientConfigAndContext<C>,
    {
        T::from_config_and_context(self, context)
    }
}

impl FromIterator<(String, String)> for ClientConfig {
    fn from_iter<I>(iter: I) -> Self
    where
        I: IntoIterator<Item = (String, String)>,
    {
        let mut config = Self::new();
        config.extend(iter);
        config
    }
}

impl Extend<(String, String)> for ClientConfig {
    fn extend<I>(&mut self, iter: I)
    where
        I: IntoIterator<Item = (String, String)>,
    {
        self.conf_map.extend(iter);
    }
}

/// A client that a [`ClientConfig`] creates.
pub trait FromClientConfig: Sized {
    /// Returns the client of `config`.
    fn from_config(config: &ClientConfig) -> KafkaResult<Self>;
}

/// A client that a [`ClientConfig`] creates with a context.
pub trait FromClientConfigAndContext<C: ClientContext>: Sized {
    /// Returns the client of `config`, with `context`.
    fn from_config_and_context(config: &ClientConfig, context: C) -> KafkaResult<Self>;
}

/// Returns whether the value of `key` may hold a secret, such as a password or a private key,
/// which no log line or error shows. The secrets include each key that Kafka's [`SslConfigs`]
/// declares as a password, also the PEM certificates.
///
/// [`SslConfigs`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/config/SslConfigs.java#L145-L152
pub(crate) fn is_secret(key: &str) -> bool {
    const SECRET_PARTS: [&str; 10] = [
        "password",
        "secret",
        "jaas",
        "oauthbearer",
        "pem",
        "keystore.key",
        "keystore.certificate.chain",
        "truststore.certificates",
        "ssl.key",
        "ssl_key",
    ];
    let key = key.to_ascii_lowercase();
    SECRET_PARTS.iter().any(|part| key.contains(part))
}

#[cfg(test)]
mod tests;
