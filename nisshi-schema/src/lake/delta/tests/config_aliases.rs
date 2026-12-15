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

use std::assert_matches;

use nisshi_sans_io::{
    ConfigResource, ErrorCode, describe_configs_response::DescribeConfigsResourceResult,
};

use super::*;

fn config(entries: &[(&str, &str)]) -> Config {
    Config::from(
        DescribeConfigsResult::default()
            .error_code(ErrorCode::None.into())
            .resource_type(ConfigResource::Topic.into())
            .resource_name("t".into())
            .configs(Some(
                entries
                    .iter()
                    .map(|(name, value)| {
                        DescribeConfigsResourceResult::default()
                            .name((*name).into())
                            .value(Some((*value).into()))
                    })
                    .collect(),
            )),
    )
}

#[test]
fn partition_columns_follow_the_alias_like_the_key() {
    let from_key = config(&[("nisshi.lake.partition", "a, b")]);
    let from_alias = config(&[("tansu.lake.partition", "a, b")]);

    assert_eq!(vec!["a", "b"], from_key.partition());
    assert_eq!(from_key.partition(), from_alias.partition());
}

#[test]
fn z_order_columns_follow_the_alias_like_the_key() {
    let from_key = config(&[("nisshi.lake.z_order", "a, b")]);
    let from_alias = config(&[("tansu.lake.z_order", "a, b")]);

    assert_eq!(vec!["a", "b"], from_key.z_order());
    assert_eq!(from_key.z_order(), from_alias.z_order());
}

#[test]
fn normalization_follows_the_alias_like_the_key() {
    for (normalize, separator) in [
        ("tansu.lake.normalize", "tansu.lake.normalize.separator"),
        ("nisshi.lake.normalize", "nisshi.lake.normalize.separator"),
    ] {
        let config = config(&[(normalize, "true"), (separator, "_")]);

        assert!(config.is_normalized(), "{normalize}");
        assert_eq!("_", config.normalize_separator(), "{separator}");
    }
}

#[test]
fn generated_columns_follow_the_alias_like_the_key() {
    for prefix in ["tansu.lake.generate.", "nisshi.lake.generate."] {
        let config = config(&[(&format!("{prefix}day"), "CAST(meta.day AS DATE)")]);

        assert_matches!(config.generated_entries().as_slice(), [(name, _)] if name == "day");
    }
}

#[test]
fn key_wins_over_alias_in_either_order() {
    for entries in [
        [
            ("tansu.lake.normalize", "false"),
            ("nisshi.lake.normalize", "true"),
        ],
        [
            ("nisshi.lake.normalize", "true"),
            ("tansu.lake.normalize", "false"),
        ],
    ] {
        assert!(config(&entries).is_normalized());
    }
}
