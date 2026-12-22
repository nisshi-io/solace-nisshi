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

//! Fuzzes [`ListOffsetsService`] end-to-end against the in-memory storage backend,
//! bypassing the wire protocol entirely: fuzzed bytes are turned directly
//! into a [`ListOffsetsRequest`] via `nisshi-sans-io`'s `arbitrary` feature, normalized by an
//! encode/decode round trip so it has the shape of a request off the wire, then run
//! through the same service the broker routes `ListOffsets` requests to. This
//! targets bugs in the storage/business logic (panics, mismatched
//! invariants) rather than the wire decoder, which `fuzz_request_decode`
//! already covers.
//!
//! Storage starts empty for every execution (no topics/groups/ACLs are
//! pre-seeded), so this mainly exercises not-found/empty-state handling;
//! seeding realistic state first is a possible follow-up.

#![no_main]

use std::sync::{Arc, LazyLock};

use libfuzzer_sys::fuzz_target;
use nisshi_fuzz_harness::{api_version, check_request, check_response};
use nisshi_sans_io::ListOffsetsRequest;
use nisshi_service::refuse_timestamps_that_need_a_newer_version;
use nisshi_storage::{ListOffsetsService, StorageContainer};
use nisshi_storage_dynostore::MemoryEngineFactory;
use rama::Service as _;
use tokio::runtime::Runtime;
use url::Url;

static RUNTIME: LazyLock<Runtime> = LazyLock::new(|| Runtime::new().expect("tokio runtime"));

fuzz_target!(|input: (u16, ListOffsetsRequest)| {
    let (selector, request) = input;
    let version = api_version::<ListOffsetsRequest>(selector);

    RUNTIME.block_on(async {
        // Serve what a client could actually have sent: the request as decoded off the wire.
        let Some(mut request) = check_request(request, version).expect("encode/decode request")
        else {
            return;
        };

        // The broker's ListOffsets route refuses a timestamp that is newer than the request's
        // version before the service sees it.
        refuse_timestamps_that_need_a_newer_version(version, &mut request);

        let mut builder = StorageContainer::builder()
            .cluster_id("fuzz")
            .node_id(111)
            .advertised_listener(Url::parse("tcp://127.0.0.1:9092").expect("static url"));
        builder.with_factory(Arc::new(MemoryEngineFactory));

        let storage = builder
            .storage(Url::parse("memory://fuzz").expect("static url"))
            .silent(true)
            .build()
            .await
            .expect("in-memory storage always builds");

        let service = ListOffsetsService { storage };

        service
            .serve(request)
            .await
            .and_then(|response| check_response(response, version).map_err(Into::into))
            .expect("served and decoded")
    });
});
