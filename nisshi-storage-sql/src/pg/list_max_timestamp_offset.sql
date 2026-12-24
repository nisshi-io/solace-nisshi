-- -*- mode: sql; sql-product: postgres; -*-
-- Copyright (c) Solace Corporation
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
-- http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

select

r.offset_id, r.timestamp

from

cluster c
join topic t on t.cluster = c.id
join topition tp on tp.topic = t.id
join watermark w on w.topition = tp.id
-- LATERAL keeps the scan within this partition. A second join on the
-- winning offset can make PostgreSQL scan every partition to build a hash
-- table. The left join keeps an empty partition distinct from a missing one.
left join lateral (
    select offset_id, timestamp
    from record
    where topition = tp.id
    and offset_id >= coalesce(w.low, 0)
    and timestamp is not null
    order by timestamp desc, offset_id asc
    limit 1
) r on true

where

c.name = $1
and t.name = $2
and tp.partition = $3;
