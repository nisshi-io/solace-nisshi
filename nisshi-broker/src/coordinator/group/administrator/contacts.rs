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

//! The contacts that this coordinator has read, each with the instant on the monotonic clock at
//! which it first read them, so that it times sessions on that clock.

use std::{collections::BTreeMap, time::SystemTime};

use tokio::time::Instant;

use super::Wrapper;

/// A member's stored last contact, and when this coordinator first read it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct FirstRead {
    last_contact: SystemTime,
    read_at: Instant,
}

/// The stored last contact of each member of each group that this coordinator has read, with the
/// instant at which it first read that value.
///
/// Every broker stores the wall-clock time of a member's contact, so a stored value means the
/// same to each of them. A broker's monotonic clock means nothing to another broker, so each
/// broker keeps this map for itself and compares stored values only for equality.
#[derive(Debug, Default)]
pub(super) struct Contacts {
    groups: BTreeMap<String, BTreeMap<String, FirstRead>>,
}

impl Contacts {
    /// Records each member's last contact. If the contact has not changed, the first read
    /// still starts the session. If a member has left, forget its contact.
    pub(super) fn observe(&mut self, group_id: &str, group: &Wrapper, now: Instant) {
        let seen = self.groups.remove(group_id).unwrap_or_default();

        let observed = group
            .member_ids()
            .into_iter()
            .filter_map(|member_id| {
                let last_contact = group.last_contact(&member_id)?;

                let read_at = seen
                    .get(&member_id)
                    .filter(|seen| seen.last_contact == last_contact)
                    .map_or(now, |seen| seen.read_at);

                Some((
                    member_id,
                    FirstRead {
                        last_contact,
                        read_at,
                    },
                ))
            })
            .collect::<BTreeMap<_, _>>();

        if !observed.is_empty() {
            _ = self.groups.insert(group_id.to_owned(), observed);
        }
    }

    /// Returns when this coordinator first read `last_contact` as the stored last contact of
    /// `member_id`, or `None` if it has not read that value for the member.
    pub(super) fn first_read(
        &self,
        group_id: &str,
        member_id: &str,
        last_contact: SystemTime,
    ) -> Option<Instant> {
        self.groups
            .get(group_id)
            .and_then(|members| members.get(member_id))
            .filter(|seen| seen.last_contact == last_contact)
            .map(|seen| seen.read_at)
    }

    /// Returns the end of the session on the monotonic clock. If the group has no contact
    /// for the member, the session has already lapsed (`None`). If this coordinator has not
    /// read the contact before, the member gets a full session starting now.
    pub(super) fn session_deadline(
        &self,
        group_id: &str,
        group: &Wrapper,
        member_id: &str,
        monotonic_now: Instant,
    ) -> Option<Instant> {
        let last_contact = group.last_contact(member_id)?;
        let read_at = self
            .first_read(group_id, member_id, last_contact)
            .unwrap_or(monotonic_now);
        Some(read_at + group.session_timeout(member_id))
    }

    /// Forgets the contacts of `group_id`.
    pub(super) fn forget(&mut self, group_id: &str) {
        _ = self.groups.remove(group_id);
    }

    /// Forgets the contacts of each group for which `keep` returns false.
    pub(super) fn retain_groups(&mut self, keep: impl Fn(&str) -> bool) {
        self.groups.retain(|group_id, _| keep(group_id));
    }
}
