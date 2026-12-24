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

-- prepare list_max_timestamp_offset (text, text, integer) as

-- Kafka answers MAX_TIMESTAMP with the record that has the largest timestamp,
-- and the lowest offset when several records have it. The query reads only
-- the records at or above watermark.low, because a record below it is
-- deleted, although it can still be stored.
--
-- The subquery reads the partition's records by the primary key range of
-- (topition, offset_id). The record table has no index on timestamp, so the
-- query reads every record of the partition at or above watermark.low.

select

r.offset_id, r.timestamp

from

cluster c
join topic t on t.cluster = c.id
join topition tp on tp.topic = t.id
join watermark w on w.topition = tp.id
-- The left join keeps the row of a partition that has no record, and its
-- offset_id is then null. A partition that does not exist has no row.
left join record r on r.topition = tp.id
    and r.offset_id = (
        select max_record.offset_id
        from record max_record
        where max_record.topition = tp.id
        and max_record.offset_id >= coalesce(w.low, 0)
        and max_record.timestamp is not null
        order by max_record.timestamp desc, max_record.offset_id asc
        limit 1)

where

c.name = $1
and t.name = $2
and tp.partition = $3;
