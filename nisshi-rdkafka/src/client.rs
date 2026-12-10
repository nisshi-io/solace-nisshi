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

//! The client context and the client, as rust-rdkafka's `rdkafka::client` offers them.

use std::{
    future::Future,
    sync::{Arc, OnceLock, mpsc},
};

use tokio::{
    runtime::{Handle, Runtime, RuntimeFlavor},
    task::JoinHandle,
};
use tracing::{debug, error, info, warn};

use crate::{
    config::RDKafkaLogLevel,
    error::{KafkaError, KafkaResult},
};

/// The worker threads of the runtime that every client of the process shares.
const RUNTIME_THREADS: usize = 2;

/// The callbacks of a client.
///
/// The consumer calls [`ClientContext::error`] for an error that no call returns, such as a
/// failed unsubscribe or a failed close when the consumer is dropped. It never calls
/// [`ClientContext::log`], because `nisshi-client` logs with `tracing`. rust-rdkafka's
/// statistics and OAuth callbacks are left out, because `nisshi-client` has neither.
pub trait ClientContext: Send + Sync {
    /// Logs `log_message` of the facility `fac` at `level`.
    fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        match level {
            RDKafkaLogLevel::Emerg
            | RDKafkaLogLevel::Alert
            | RDKafkaLogLevel::Critical
            | RDKafkaLogLevel::Error => error!(fac, log_message),
            RDKafkaLogLevel::Warning => warn!(fac, log_message),
            RDKafkaLogLevel::Notice | RDKafkaLogLevel::Info => info!(fac, log_message),
            RDKafkaLogLevel::Debug => debug!(fac, log_message),
        }
    }

    /// Reports `error`, which no call returns, with `reason`.
    fn error(&self, error: KafkaError, reason: &str) {
        error!(%error, reason);
    }
}

/// A [`ClientContext`] without callbacks of its own.
#[derive(Clone, Copy, Debug, Default)]
pub struct DefaultClientContext;

impl ClientContext for DefaultClientContext {}

/// The client of a consumer, which holds its context, and reaches the runtime that runs the
/// clients' drivers.
#[derive(Debug)]
pub struct Client<C: ClientContext = DefaultClientContext> {
    context: Arc<C>,
    runtime: Handle,
}

impl<C: ClientContext> Client<C> {
    /// Returns a client with `context`. Returns [`KafkaError::ClientCreation`] when the
    /// process can't start the clients' runtime.
    pub(crate) fn new(context: Arc<C>) -> KafkaResult<Self> {
        shared_runtime().map(|runtime| Self {
            context,
            runtime: runtime.handle().clone(),
        })
    }

    /// Returns the context of the client.
    pub fn context(&self) -> &Arc<C> {
        &self.context
    }

    /// Returns the clients' runtime, on which a client spawns its driver.
    pub(crate) fn runtime(&self) -> &Handle {
        &self.runtime
    }

    /// Runs `future` on the clients' runtime, and returns its task.
    pub(crate) fn spawn<T>(&self, future: impl Future<Output = T> + Send + 'static) -> JoinHandle<T>
    where
        T: Send + 'static,
    {
        self.runtime.spawn(future)
    }

    /// Runs `future` on the clients' runtime, and blocks the calling thread until it ends, as
    /// [`blocking`] blocks. Returns [`KafkaError::Canceled`] when the task ends without an
    /// outcome, because it panicked.
    pub(crate) fn block_on<T>(
        &self,
        future: impl Future<Output = T> + Send + 'static,
    ) -> KafkaResult<T>
    where
        T: Send + 'static,
    {
        let (sender, receiver) = mpsc::sync_channel(1);
        drop(self.runtime.spawn(async move {
            _ = sender.send(future.await);
        }));
        blocking(|| receiver.recv()).map_err(|_| KafkaError::Canceled)
    }
}

/// Returns the runtime that runs the driver of every client of the process, and the calls that
/// a client blocks on. The process starts it with its first client, and keeps it until it
/// exits, so that no client drops a runtime inside a task, which panics.
fn shared_runtime() -> KafkaResult<&'static Runtime> {
    static RUNTIME: OnceLock<Result<Runtime, String>> = OnceLock::new();

    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(RUNTIME_THREADS)
                .thread_name("nisshi-rdkafka")
                .enable_all()
                .build()
                .map_err(|error| error.to_string())
        })
        .as_ref()
        .map_err(|error| KafkaError::ClientCreation(error.clone()))
}

/// Returns whether the calling thread runs a task of a current-thread Tokio runtime, which a
/// blocking call stops.
pub(crate) fn on_current_thread_runtime() -> bool {
    Handle::try_current()
        .is_ok_and(|handle| handle.runtime_flavor() == RuntimeFlavor::CurrentThread)
}

/// Runs `wait`, which blocks the thread. Inside a task of a multi-thread Tokio runtime, it
/// runs inside [`tokio::task::block_in_place`], so that the runtime moves its other tasks to
/// another thread. A current-thread runtime offers no other thread, so `wait` blocks it.
pub(crate) fn blocking<T>(wait: impl FnOnce() -> T) -> T {
    match Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(wait)
        }
        _ => wait(),
    }
}
