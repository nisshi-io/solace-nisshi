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

//! A broker that the `Builder` built stops its storage's background work when its run ends, even
//! while another copy of the broker remains. If its run is dropped instead, or the broker never
//! runs, the storage stops once the last copy of the broker and of its run is dropped. Each case
//! cancels the token that the engine watches, and the engine's background work may still be
//! ending after that.

use std::{sync::Arc, time::Duration};

use anyhow::{Result, anyhow};
use nisshi_sans_io::ErrorCode;
use tokio::time::{Instant, timeout};
use tokio_util::sync::CancellationToken;

use crate::common::{
    init_tracing, recording_factory::RecordingFactory, test_broker, wire::wait_until_listening,
};

const TEST_TIMEOUT: Duration = Duration::from_secs(30);

const SCHEME: &str = "recorded";

/// The current-thread runtime of `#[tokio::test]` runs the serve task only while the test awaits,
/// so a storage that is still running right after the drop shows that the serve task's broker
/// kept the stopper.
#[tokio::test]
async fn a_dropped_run_stops_the_storage() -> Result<()> {
    let _guard = init_tracing()?;

    let factory = RecordingFactory::new(SCHEME);
    let (builder, addr) =
        test_broker::builder(vec![Arc::new(factory.clone())], &format!("{SCHEME}://")).await?;
    let broker = builder.build().await?;
    let storage = factory.storage_cancellation()?;
    let mut run = Box::pin(broker.run(Instant::now()));

    // Polls the run until it listens, so that the run has started its serve task.
    tokio::select! {
        ran = &mut run => return Err(anyhow!("the run ended before it listened: {ran:?}")),
        listening = wait_until_listening(addr) => listening?,
    }
    assert!(!storage.is_cancelled());

    drop(run);

    assert!(storage.is_cancelled());
    Ok(())
}

#[tokio::test]
async fn a_run_that_ends_on_its_token_stops_the_storage_while_a_copy_of_the_broker_remains()
-> Result<()> {
    let _guard = init_tracing()?;

    let factory = RecordingFactory::new(SCHEME);
    let token = CancellationToken::new();
    let (builder, addr) =
        test_broker::builder(vec![Arc::new(factory.clone())], &format!("{SCHEME}://")).await?;
    let broker = builder
        .cancellation(token.clone())
        .shutdown_grace(Duration::from_millis(100))
        .build()
        .await?;
    let storage = factory.storage_cancellation()?;
    let copy = broker.clone();

    let run = tokio::spawn(broker.run(Instant::now()));
    wait_until_listening(addr).await?;
    token.cancel();

    assert_eq!(ErrorCode::None, timeout(TEST_TIMEOUT, run).await???);
    assert!(storage.is_cancelled());

    drop(copy);
    Ok(())
}

#[tokio::test]
async fn a_kept_copy_of_the_broker_keeps_the_storage_running_until_it_is_dropped() -> Result<()> {
    let _guard = init_tracing()?;

    let factory = RecordingFactory::new(SCHEME);
    let (builder, _) =
        test_broker::builder(vec![Arc::new(factory.clone())], &format!("{SCHEME}://")).await?;
    let broker = builder.build().await?;
    let storage = factory.storage_cancellation()?;
    let copy = broker.clone();

    drop(broker);
    assert!(!storage.is_cancelled());

    drop(copy);
    assert!(storage.is_cancelled());
    Ok(())
}

#[tokio::test]
async fn a_build_that_fails_after_building_the_engine_stops_the_storage() -> Result<()> {
    let _guard = init_tracing()?;

    let factory = RecordingFactory::failing_after_building(SCHEME);
    let (builder, _) =
        test_broker::builder(vec![Arc::new(factory.clone())], &format!("{SCHEME}://")).await?;

    let Err(err) = builder.build().await else {
        return Err(anyhow!("the build succeeded with a factory that fails"));
    };

    assert!(matches!(err, nisshi_broker::Error::Storage(_)), "{err:?}");
    assert!(factory.storage_cancellation()?.is_cancelled());
    Ok(())
}
