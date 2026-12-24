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

//! Factories for group coordinators on the broker's storage.

use nisshi_broker::coordinator::group::administrator::{Controller, GroupCoordinatorConfig};
use nisshi_storage::ArcDynStorage;

/// Nisshi's coordinator, with [`controller_config`].
pub(crate) fn controller()
-> impl Fn(ArcDynStorage) -> Controller<ArcDynStorage> + Send + Sync + 'static {
    |storage| Controller::new(storage, controller_config())
}

/// The settings of the coordinator that [`controller`] builds.
pub(crate) fn controller_config() -> GroupCoordinatorConfig {
    GroupCoordinatorConfig::default()
}
