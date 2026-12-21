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

use std::{assert_matches, time::Duration};

use crate::{
    Error,
    consumer::{Consumer, Wait},
};

/// A wait returns why the driver stopped also when a change of the consumer and its deadline
/// are ready at the same time.
#[tokio::test]
async fn wait_after_the_driver_stopped_returns_consumer_stopped() {
    let consumer = Consumer::new([("bootstrap.servers", "127.0.0.1:1")]).unwrap();
    consumer.cancel.cancel();
    consumer.shared.stopped.cancelled().await;

    // The driver counted a change as it stopped, so a wait from before the first change has a
    // change ready, and a zero timeout makes its deadline ready too. Each wait would pick one
    // of the ready branches at random without a fixed order, so the test waits many times.
    let wait = Wait {
        seen: 0,
        wake_at: None,
    };
    for _ in 0..64 {
        let waited = consumer.wait(&wait, Duration::ZERO).await;
        assert_matches!(waited, Err(Error::ConsumerStopped(_)));
    }
}
