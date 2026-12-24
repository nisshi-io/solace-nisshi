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

use nisshi_storage::{ArcDynStorage, RequestChannelService};
use pretty_assertions::assert_eq;

use super::{super::*, group, join_group};

async fn assert_refusal_without_storage(group: Wrapper) -> Result<()> {
    let (sender, mut requests) = nisshi_storage::bounded_channel(1);
    let storage: ArcDynStorage = Arc::new(RequestChannelService::new(sender));
    let controller = Controller::with_storage(storage)?;
    controller.cache(
        join_group::GROUP,
        group.clone(),
        None,
        u64::MAX,
        Observation::Read,
    )?;

    let response = tokio::select! {
        reply = join_group::join(&controller, 0, "member") => reply?,
        _ = requests.recv() => panic!("a refused join requested storage"),
    };

    assert_eq!(
        i16::from(ErrorCode::InvalidSessionTimeout),
        response.error_code
    );
    assert!(requests.is_empty());
    let (cached, _) = controller
        .cached(join_group::GROUP, Duration::MAX)?
        .expect("cached group");
    assert_eq!(group, cached);
    Ok(())
}

#[tokio::test]
async fn refused_join_leaves_a_forming_group_unchanged_without_reading_storage() -> Result<()> {
    assert_refusal_without_storage(Wrapper::Forming(Inner::new())).await
}

#[tokio::test]
async fn refused_join_leaves_a_stable_group_unchanged_without_reading_storage() -> Result<()> {
    assert_refusal_without_storage(group::formed("leader", &[("leader", 0)])).await
}
