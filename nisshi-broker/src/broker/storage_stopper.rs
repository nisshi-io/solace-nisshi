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

use std::sync::Arc;

use tokio_util::sync::{CancellationToken, DropGuard};

/// Stops a storage's background work, such as the deletion of retired objects, when
/// [`StorageStopper::stop`] is called or when its last copy is dropped.
///
/// Copies share one token, so dropping a copy stops the storage only if no other copy remains.
#[derive(Clone, Debug)]
pub(super) struct StorageStopper {
    /// The token that the storage watches.
    token: CancellationToken,

    /// Cancels `token` when the last copy is dropped.
    _on_last_drop: Arc<DropGuard>,
}

impl StorageStopper {
    /// Returns a stopper for the storage that watches `token`.
    pub(super) fn new(token: CancellationToken) -> Self {
        Self {
            _on_last_drop: Arc::new(token.clone().drop_guard()),
            token,
        }
    }

    /// Stops the storage now, even while other copies remain.
    pub(super) fn stop(&self) {
        self.token.cancel();
    }
}
