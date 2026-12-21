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

//! Messages and their headers, as rust-rdkafka's `rdkafka::message` offers them.

use std::{fmt, marker::PhantomData, str, time::SystemTime};

use bytes::Bytes;
use nisshi_client::consumer::{ConsumerRecord, OffsetAndMetadata, Partition};
use nisshi_sans_io::TimestampType;

use crate::util::millis_to_epoch;

/// The timestamp of a message.
#[derive(Debug, PartialOrd, Ord, PartialEq, Eq, Clone, Copy)]
pub enum Timestamp {
    /// The message has no timestamp.
    NotAvailable,
    /// The time at which the producer created the message, in milliseconds since the epoch.
    CreateTime(i64),
    /// The time at which the broker appended the message, in milliseconds since the epoch.
    LogAppendTime(i64),
}

impl Timestamp {
    /// Returns the milliseconds since the epoch, or `None` for a message without a timestamp.
    pub fn to_millis(self) -> Option<i64> {
        match self {
            Self::NotAvailable | Self::CreateTime(-1) | Self::LogAppendTime(-1) => None,
            Self::CreateTime(millis) | Self::LogAppendTime(millis) => Some(millis),
        }
    }

    /// Returns the current time as a [`Timestamp::CreateTime`].
    pub fn now() -> Self {
        Self::from(SystemTime::now())
    }

    fn of(record: &ConsumerRecord) -> Self {
        match record.timestamp_type {
            TimestampType::CreateTime => Self::CreateTime(record.timestamp),
            TimestampType::LogAppendTime => Self::LogAppendTime(record.timestamp),
        }
    }
}

impl From<i64> for Timestamp {
    fn from(millis: i64) -> Self {
        Self::CreateTime(millis)
    }
}

impl From<SystemTime> for Timestamp {
    fn from(time: SystemTime) -> Self {
        Self::CreateTime(millis_to_epoch(time))
    }
}

/// A conversion of bytes to a borrowed value, for [`Message::payload_view`] and
/// [`Message::key_view`].
pub trait FromBytes {
    /// Why the bytes can't be converted.
    type Error;

    /// Returns the value of `bytes`.
    fn from_bytes(bytes: &[u8]) -> Result<&Self, Self::Error>;
}

impl FromBytes for [u8] {
    type Error = ();

    fn from_bytes(bytes: &[u8]) -> Result<&Self, Self::Error> {
        Ok(bytes)
    }
}

impl FromBytes for str {
    type Error = str::Utf8Error;

    fn from_bytes(bytes: &[u8]) -> Result<&Self, Self::Error> {
        str::from_utf8(bytes)
    }
}

/// A conversion of a value to bytes, for [`OwnedHeaders::insert`].
pub trait ToBytes {
    /// Returns the bytes of the value.
    fn to_bytes(&self) -> &[u8];
}

impl ToBytes for [u8] {
    fn to_bytes(&self) -> &[u8] {
        self
    }
}

impl ToBytes for str {
    fn to_bytes(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl ToBytes for Vec<u8> {
    fn to_bytes(&self) -> &[u8] {
        self.as_slice()
    }
}

impl ToBytes for String {
    fn to_bytes(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl<T: ToBytes> ToBytes for &T {
    fn to_bytes(&self) -> &[u8] {
        (*self).to_bytes()
    }
}

impl ToBytes for () {
    fn to_bytes(&self) -> &[u8] {
        &[]
    }
}

impl<const N: usize> ToBytes for [u8; N] {
    fn to_bytes(&self) -> &[u8] {
        self
    }
}

/// A header of a message: a key, and a value that may be null.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd)]
pub struct Header<'a, V> {
    /// The key of the header.
    pub key: &'a str,
    /// The value of the header, or `None` for a null value.
    pub value: Option<V>,
}

impl<'a> Header<'a, &'a [u8]> {
    fn parse<V>(&self) -> Result<Header<'a, &'a V>, V::Error>
    where
        V: FromBytes + ?Sized,
    {
        Ok(Header {
            key: self.key,
            value: self.value.map(V::from_bytes).transpose()?,
        })
    }
}

/// The headers of a message, in their order in the message.
pub trait Headers {
    /// Returns the number of headers.
    fn count(&self) -> usize;

    /// Returns the header at `idx`.
    ///
    /// Panics when `idx` is not below [`Headers::count`], as rust-rdkafka does.
    fn get(&self, idx: usize) -> Header<'_, &[u8]> {
        self.try_get(idx).unwrap_or_else(|| {
            panic!(
                "headers index out of bounds: the count is {} but the index is {idx}",
                self.count()
            )
        })
    }

    /// Returns the header at `idx`, with its value converted to `V`.
    ///
    /// Panics when `idx` is not below [`Headers::count`], as rust-rdkafka does.
    fn get_as<V>(&self, idx: usize) -> Result<Header<'_, &V>, V::Error>
    where
        V: FromBytes + ?Sized,
    {
        self.try_get_as(idx).unwrap_or_else(|| {
            panic!(
                "headers index out of bounds: the count is {} but the index is {idx}",
                self.count()
            )
        })
    }

    /// Returns the header at `idx`, or `None` when `idx` is not below [`Headers::count`].
    fn try_get(&self, idx: usize) -> Option<Header<'_, &[u8]>>;

    /// Returns the header at `idx` with its value converted to `V`, or `None` when `idx` is
    /// not below [`Headers::count`].
    fn try_get_as<V>(&self, idx: usize) -> Option<Result<Header<'_, &V>, V::Error>>
    where
        V: FromBytes + ?Sized,
    {
        self.try_get(idx).map(|header| header.parse())
    }

    /// Returns an iterator over the headers, in their order.
    fn iter(&self) -> HeadersIter<'_, Self>
    where
        Self: Sized,
    {
        HeadersIter {
            headers: self,
            index: 0,
        }
    }
}

/// An iterator over [`Headers`].
#[derive(Debug)]
pub struct HeadersIter<'a, H> {
    headers: &'a H,
    index: usize,
}

impl<'a, H> Iterator for HeadersIter<'a, H>
where
    H: Headers,
{
    type Item = Header<'a, &'a [u8]>;

    fn next(&mut self) -> Option<Self::Item> {
        let header = self.headers.try_get(self.index)?;
        self.index += 1;
        Some(header)
    }
}

/// The headers of a message that a consumer returned.
///
/// Their `Debug` shows only how many there are, because a header value may hold a secret,
/// such as a token, and a message's `Debug` may reach a log.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct BorrowedHeaders {
    headers: Vec<(String, Option<Bytes>)>,
}

impl fmt::Debug for BorrowedHeaders {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BorrowedHeaders")
            .field("count", &self.headers.len())
            .finish_non_exhaustive()
    }
}

impl BorrowedHeaders {
    /// Returns a copy of the headers that outlives the message.
    pub fn detach(&self) -> OwnedHeaders {
        OwnedHeaders(self.clone())
    }
}

impl Headers for BorrowedHeaders {
    fn count(&self) -> usize {
        self.headers.len()
    }

    fn try_get(&self, idx: usize) -> Option<Header<'_, &[u8]>> {
        self.headers.get(idx).map(|(key, value)| Header {
            key: key.as_str(),
            value: value.as_deref(),
        })
    }
}

/// Headers that own their keys and values. Their `Debug` shows only how many there are, as
/// that of [`BorrowedHeaders`] does.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct OwnedHeaders(BorrowedHeaders);

impl fmt::Debug for OwnedHeaders {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedHeaders")
            .field("count", &self.0.headers.len())
            .finish_non_exhaustive()
    }
}

impl OwnedHeaders {
    /// Returns empty headers.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns empty headers with room for `initial_capacity` headers.
    pub fn new_with_capacity(initial_capacity: usize) -> Self {
        Self(BorrowedHeaders {
            headers: Vec::with_capacity(initial_capacity),
        })
    }

    /// Returns these headers with `header` added at the end.
    #[must_use]
    pub fn insert<V>(mut self, header: Header<'_, &V>) -> Self
    where
        V: ToBytes + ?Sized,
    {
        self.0.headers.push((
            header.key.to_owned(),
            header
                .value
                .map(|value| Bytes::copy_from_slice(value.to_bytes())),
        ));
        self
    }

    /// Returns the headers as [`BorrowedHeaders`].
    pub fn as_borrowed(&self) -> &BorrowedHeaders {
        &self.0
    }
}

impl Headers for OwnedHeaders {
    fn count(&self) -> usize {
        self.0.count()
    }

    fn try_get(&self, idx: usize) -> Option<Header<'_, &[u8]>> {
        self.0.try_get(idx)
    }
}

/// A message that a consumer returned, or another message.
///
/// rust-rdkafka's trait also has `payload_mut`, an `unsafe fn`, which this crate leaves out,
/// because the workspace forbids unsafe code.
pub trait Message {
    /// The type of the headers of the message.
    type Headers: Headers;

    /// Returns the key, or `None` for a null key.
    fn key(&self) -> Option<&[u8]>;

    /// Returns the value, or `None` for a null value.
    fn payload(&self) -> Option<&[u8]>;

    /// Returns the topic.
    fn topic(&self) -> &str;

    /// Returns the partition.
    fn partition(&self) -> i32;

    /// Returns the offset in the partition.
    fn offset(&self) -> i64;

    /// Returns the timestamp.
    fn timestamp(&self) -> Timestamp;

    /// Returns the value converted to `P`, without a copy.
    fn payload_view<P: ?Sized + FromBytes>(&self) -> Option<Result<&P, P::Error>> {
        self.payload().map(P::from_bytes)
    }

    /// Returns the key converted to `K`, without a copy.
    fn key_view<K: ?Sized + FromBytes>(&self) -> Option<Result<&K, K::Error>> {
        self.key().map(K::from_bytes)
    }

    /// Returns the headers, or `None` for a message without headers.
    fn headers(&self) -> Option<&Self::Headers>;
}

/// A message that a consumer returned, which can't outlive the consumer.
///
/// The message owns its record: the lifetime keeps the shape of rust-rdkafka's message, whose
/// memory belongs to librdkafka.
pub struct BorrowedMessage<'a> {
    record: ConsumerRecord,
    headers: Option<BorrowedHeaders>,
    _consumer: PhantomData<&'a ()>,
}

impl BorrowedMessage<'_> {
    pub(crate) fn new(mut record: ConsumerRecord) -> Self {
        let headers = std::mem::take(&mut record.headers);
        Self {
            headers: (!headers.is_empty()).then_some(BorrowedHeaders { headers }),
            record,
            _consumer: PhantomData,
        }
    }

    /// Returns the length of the key, or 0 for a null key.
    pub fn key_len(&self) -> usize {
        self.record.key.as_ref().map_or(0, Bytes::len)
    }

    /// Returns the length of the value, or 0 for a null value.
    pub fn payload_len(&self) -> usize {
        self.record.value.as_ref().map_or(0, Bytes::len)
    }

    /// Returns a copy of the message that outlives the consumer.
    pub fn detach(&self) -> OwnedMessage {
        OwnedMessage {
            payload: self.payload().map(<[u8]>::to_vec),
            key: self.key().map(<[u8]>::to_vec),
            topic: self.record.topic.clone(),
            timestamp: self.timestamp(),
            partition: self.record.partition,
            offset: self.record.offset,
            headers: self.headers.as_ref().map(BorrowedHeaders::detach),
        }
    }

    /// Returns the partition of the message.
    pub(crate) fn topic_partition(&self) -> Partition {
        Partition::new(self.record.topic.clone(), self.record.partition)
    }

    /// Returns the offset that a commit of this message stores: the offset after it, with the
    /// leader epoch of its batch, as Kafka's Java consumer commits it.
    pub(crate) fn next_offset(&self) -> OffsetAndMetadata {
        OffsetAndMetadata {
            offset: self.record.offset.saturating_add(1),
            leader_epoch: self.record.leader_epoch,
            metadata: String::new(),
        }
    }
}

impl fmt::Debug for BorrowedMessage<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BorrowedMessage")
            .field("topic", &self.record.topic)
            .field("partition", &self.record.partition)
            .field("offset", &self.record.offset)
            .finish_non_exhaustive()
    }
}

impl Message for BorrowedMessage<'_> {
    type Headers = BorrowedHeaders;

    fn key(&self) -> Option<&[u8]> {
        self.record.key.as_deref()
    }

    fn payload(&self) -> Option<&[u8]> {
        self.record.value.as_deref()
    }

    fn topic(&self) -> &str {
        &self.record.topic
    }

    fn partition(&self) -> i32 {
        self.record.partition
    }

    fn offset(&self) -> i64 {
        self.record.offset
    }

    fn timestamp(&self) -> Timestamp {
        Timestamp::of(&self.record)
    }

    fn headers(&self) -> Option<&BorrowedHeaders> {
        self.headers.as_ref()
    }
}

/// A message that owns its content, and outlives the consumer that returned it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedMessage {
    payload: Option<Vec<u8>>,
    key: Option<Vec<u8>>,
    topic: String,
    timestamp: Timestamp,
    partition: i32,
    offset: i64,
    headers: Option<OwnedHeaders>,
}

impl OwnedMessage {
    /// Returns a message with this content.
    pub fn new(
        payload: Option<Vec<u8>>,
        key: Option<Vec<u8>>,
        topic: String,
        timestamp: Timestamp,
        partition: i32,
        offset: i64,
        headers: Option<OwnedHeaders>,
    ) -> Self {
        Self {
            payload,
            key,
            topic,
            timestamp,
            partition,
            offset,
            headers,
        }
    }

    /// Removes the headers, and returns them.
    pub fn detach_headers(&mut self) -> Option<OwnedHeaders> {
        self.headers.take()
    }

    /// Returns this message with `headers`.
    #[must_use]
    pub fn replace_headers(mut self, headers: Option<OwnedHeaders>) -> Self {
        self.headers = headers;
        self
    }

    /// Returns this message with `payload`.
    #[must_use]
    pub fn set_payload(mut self, payload: Option<Vec<u8>>) -> Self {
        self.payload = payload;
        self
    }

    /// Returns this message with `key`.
    #[must_use]
    pub fn set_key(mut self, key: Option<Vec<u8>>) -> Self {
        self.key = key;
        self
    }

    /// Returns this message with `topic`.
    #[must_use]
    pub fn set_topic(mut self, topic: String) -> Self {
        self.topic = topic;
        self
    }

    /// Returns this message with `timestamp`.
    #[must_use]
    pub fn set_timestamp(mut self, timestamp: Timestamp) -> Self {
        self.timestamp = timestamp;
        self
    }

    /// Returns this message with `partition`.
    #[must_use]
    pub fn set_partition(mut self, partition: i32) -> Self {
        self.partition = partition;
        self
    }

    /// Returns this message with `offset`.
    #[must_use]
    pub fn set_offset(mut self, offset: i64) -> Self {
        self.offset = offset;
        self
    }
}

impl Message for OwnedMessage {
    type Headers = OwnedHeaders;

    fn key(&self) -> Option<&[u8]> {
        self.key.as_deref()
    }

    fn payload(&self) -> Option<&[u8]> {
        self.payload.as_deref()
    }

    fn topic(&self) -> &str {
        &self.topic
    }

    fn partition(&self) -> i32 {
        self.partition
    }

    fn offset(&self) -> i64 {
        self.offset
    }

    fn timestamp(&self) -> Timestamp {
        self.timestamp
    }

    fn headers(&self) -> Option<&OwnedHeaders> {
        self.headers.as_ref()
    }
}

#[cfg(test)]
mod tests;
