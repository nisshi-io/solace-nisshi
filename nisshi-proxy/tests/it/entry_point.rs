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

//! The proxy's entry points for a binary that embeds it.

use nisshi_proxy::{Error, Proxy};
use nisshi_sans_io::ErrorCode;
use url::Url;

/// Accepts a function with the arguments of [`Proxy::main`].
fn accepts_main<F, Running>(_main: F)
where
    F: Fn(Url, Url, Url, Option<Url>) -> Running,
    Running: Future<Output = Result<ErrorCode, Error>>,
{
}

/// `Proxy::main` keeps its four arguments, so a caller that does not record still compiles.
#[test]
fn main_takes_the_listener_advertised_listener_origin_and_otlp_endpoint() {
    accepts_main(Proxy::main);
}
