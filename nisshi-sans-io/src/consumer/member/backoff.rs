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

use std::{
    collections::hash_map::RandomState,
    hash::{BuildHasher as _, Hasher as _},
    time::Duration,
};

/// The delay before each retry of a failed request: it doubles with each attempt, up to a
/// maximum, and varies by up to 20% either way.
///
/// This is Kafka's [`ExponentialBackoff`], with the base and the jitter of
/// [`CommonClientConfigs`]. When the initial delay is not below the maximum, each delay is the
/// maximum, without jitter.
///
/// [`ExponentialBackoff`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/utils/ExponentialBackoff.java#L41-L63
/// [`CommonClientConfigs`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/CommonClientConfigs.java#L99-L109
#[derive(Clone, Debug)]
pub(super) struct ExponentialBackoff {
    initial: Duration,
    maximum: Duration,
    maximum_exponent: f64,
}

impl ExponentialBackoff {
    const BASE: f64 = 2.0;
    const JITTER: f64 = 0.2;

    pub(super) fn new(initial: Duration, maximum: Duration) -> Self {
        let initial = initial.min(maximum);
        let maximum_exponent = if maximum > initial {
            (maximum.as_secs_f64() / initial.as_secs_f64().max(0.001)).log2()
        } else {
            0.0
        };

        Self {
            initial,
            maximum,
            maximum_exponent,
        }
    }

    /// Returns the delay before the retry that follows `attempts` failed attempts.
    pub(super) fn delay(&self, attempts: u32) -> Duration {
        if self.maximum_exponent == 0.0 {
            return self.initial;
        }

        let exponent = f64::from(attempts).min(self.maximum_exponent);
        let seconds = self.initial.as_secs_f64() * Self::BASE.powf(exponent) * jitter_factor();
        Duration::try_from_secs_f64(seconds).map_or(self.maximum, |delay| delay.min(self.maximum))
    }
}

/// Returns a random factor between `1 - JITTER` and `1 + JITTER`.
///
/// Each `RandomState` has random keys, so the hash of nothing under them is a random number.
/// The member takes randomness from the standard library this way, instead of from a crate.
fn jitter_factor() -> f64 {
    let random = RandomState::new().build_hasher().finish() >> 32;
    let unit = u32::try_from(random).map_or(0.5, |random| {
        f64::from(random) / (f64::from(u32::MAX) + 1.0)
    });
    1.0 - ExponentialBackoff::JITTER + 2.0 * ExponentialBackoff::JITTER * unit
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEN_MILLISECONDS: Duration = Duration::from_millis(10);
    const ONE_HUNDRED_MILLISECONDS: Duration = Duration::from_millis(100);

    #[test]
    fn delay_doubles_within_the_jitter() {
        let backoff = ExponentialBackoff::new(TEN_MILLISECONDS, Duration::from_secs(1));

        for attempts in 0..4 {
            let expected = TEN_MILLISECONDS * 2u32.pow(attempts);
            for _ in 0..100 {
                let delay = backoff.delay(attempts);
                assert!(delay >= expected.mul_f64(0.8), "{attempts}: {delay:?}");
                assert!(delay <= expected.mul_f64(1.2), "{attempts}: {delay:?}");
            }
        }
    }

    #[test]
    fn delay_never_exceeds_the_maximum() {
        let backoff = ExponentialBackoff::new(TEN_MILLISECONDS, ONE_HUNDRED_MILLISECONDS);

        for _ in 0..100 {
            let delay = backoff.delay(u32::MAX);
            assert!(delay <= ONE_HUNDRED_MILLISECONDS, "{delay:?}");
            assert!(delay >= ONE_HUNDRED_MILLISECONDS.mul_f64(0.8), "{delay:?}");
        }
    }

    #[test]
    fn initial_delay_above_the_maximum_is_the_maximum() {
        let backoff = ExponentialBackoff::new(Duration::from_secs(2), Duration::from_secs(1));

        assert_eq!(Duration::from_secs(1), backoff.delay(0));
        assert_eq!(Duration::from_secs(1), backoff.delay(5));
    }

    #[test]
    fn jitter_varies() {
        let factors = (0..100)
            .map(|_| jitter_factor().to_bits())
            .collect::<std::collections::BTreeSet<_>>();
        assert!(factors.len() > 1);
    }
}
