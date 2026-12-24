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

use prometheus::proto::{Gauge, Metric, MetricFamily, MetricType};

use super::*;

/// A real instrument cannot produce this case while [`naming`] matches the exporter, so the
/// test builds the gathered family by hand.
#[test]
fn a_family_that_no_instrument_renders_to_is_dropped_as_unmatched() {
    let filter = ScrapeFilter::new(Some(HashSet::from(["app.records".to_owned()])), None);
    let mut gauge = Gauge::default();
    gauge.set_value(7.0);
    let mut metric = Metric::default();
    metric.set_gauge(gauge);
    let mut family = MetricFamily::default();
    family.set_name("app_unknown".to_owned());
    family.set_field_type(MetricType::GAUGE);
    family.set_metric(vec![metric]);

    let admitted = filter.admitted(vec![family]);

    assert!(admitted.families.is_empty(), "{:?}", admitted.families);
    assert_eq!(vec!["app_unknown".to_owned()], admitted.unmatched);
    assert!(admitted.shared.is_empty(), "{:?}", admitted.shared);
}
