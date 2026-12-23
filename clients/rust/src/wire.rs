//! The bytes of the protocol, whose specification is `docs/transport/native-protocol.md`.

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::client::Header;
use crate::error::{Error, Result};

pub(crate) const MAGIC: &[u8; 4] = b"SRWV";
pub(crate) const VERSION: u8 = 1;
pub(crate) const REQUEST_HEADER: usize = 12;
pub(crate) const RESPONSE_HEADER: usize = 14;
pub(crate) const MAX_PAYLOAD: usize = 100 * 1024 * 1024;
pub(crate) const COMPRESSED: u8 = 0x01;

/// The operations this client uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub(crate) enum OpCode {
    Handshake = 0x0001,
    GetMetadata = 0x0004,
    Produce = 0x0100,
    Fetch = 0x0200,
    CommitOffset = 0x0300,
    FetchOffset = 0x0301,
    ListOffsets = 0x0302,
    JoinGroup = 0x0400,
    SyncGroup = 0x0401,
    LeaveGroup = 0x0402,
    Heartbeat = 0x0403,
    FindCoordinator = 0x0407,
    CreateTopic = 0x0500,
    DeleteTopic = 0x0501,
    Error = 0xFF00,
}

/// Appends big-endian primitives. What does not fit the protocol is told by [`Writer::finish`].
#[derive(Default)]
pub(crate) struct Writer {
    buffer: BytesMut,
    error: Option<Error>,
}

impl Writer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn finish(self) -> Result<Bytes> {
        if let Some(error) = self.error {
            return Err(error);
        }
        if self.buffer.len() > MAX_PAYLOAD {
            return Err(Error::Invalid(format!(
                "a request of {} bytes is larger than the protocol takes ({MAX_PAYLOAD})",
                self.buffer.len()
            )));
        }
        Ok(self.buffer.freeze())
    }

    pub fn i8(mut self, value: i8) -> Self {
        self.buffer.put_i8(value);
        self
    }

    pub fn i16(mut self, value: i16) -> Self {
        self.buffer.put_i16(value);
        self
    }

    pub fn i32(mut self, value: i32) -> Self {
        self.buffer.put_i32(value);
        self
    }

    pub fn i64(mut self, value: i64) -> Self {
        self.buffer.put_i64(value);
        self
    }

    pub fn string(mut self, value: &str) -> Self {
        let Ok(length) = i16::try_from(value.len()) else {
            return self.too_large(value.len(), "bytes of a string");
        };
        self.buffer.put_i16(length);
        self.buffer.put_slice(value.as_bytes());
        self
    }

    pub fn no_string(self) -> Self {
        self.i16(-1)
    }

    pub fn count16(self, count: usize) -> Self {
        match i16::try_from(count) {
            Ok(count) => self.i16(count),
            Err(_) => self.too_large(count, "entries"),
        }
    }

    pub fn count32(self, count: usize) -> Self {
        match i32::try_from(count) {
            Ok(count) => self.i32(count),
            Err(_) => self.too_large(count, "entries"),
        }
    }

    pub fn blob(mut self, value: Option<&[u8]>) -> Self {
        match value {
            None => self.i32(-1),
            Some(value) => {
                self = self.count32(value.len());
                self.buffer.put_slice(value);
                self
            }
        }
    }

    pub fn headers(mut self, headers: &[Header]) -> Self {
        self = self.count32(headers.len());
        for header in headers {
            self = self.blob(Some(header.key.as_bytes())).blob(header.value.as_deref());
        }
        self
    }

    fn too_large(mut self, count: usize, what: &str) -> Self {
        self.error = Some(Error::Invalid(format!("{count} {what} do not fit the protocol")));
        self
    }
}

/// Reads big-endian primitives; blobs are parts of the payload.
pub(crate) struct Reader(pub Bytes);

impl Reader {
    fn take(&mut self, count: usize) -> Result<Bytes> {
        if count > self.0.len() {
            return Err(Error::Protocol(format!("{count} bytes expected, {} left", self.0.len())));
        }
        Ok(self.0.split_to(count))
    }

    pub fn u16(&mut self) -> Result<u16> {
        Ok(self.take(2)?.get_u16())
    }

    pub fn i16(&mut self) -> Result<i16> {
        Ok(self.take(2)?.get_i16())
    }

    pub fn i32(&mut self) -> Result<i32> {
        Ok(self.take(4)?.get_i32())
    }

    pub fn i64(&mut self) -> Result<i64> {
        Ok(self.take(8)?.get_i64())
    }

    /// A string; none is read as an empty one.
    pub fn string(&mut self) -> Result<String> {
        let length = usize::try_from(self.i16()?).unwrap_or(0);
        text(&self.take(length)?)
    }

    pub fn blob(&mut self) -> Result<Option<Bytes>> {
        match usize::try_from(self.i32()?) {
            Ok(length) => self.take(length).map(Some),
            Err(_) => Ok(None),
        }
    }

    /// How many entries follow, each of at least `size` bytes, so that a wrong count allocates nothing.
    fn count(&self, count: i32, size: usize) -> Result<usize> {
        match usize::try_from(count) {
            Ok(count) if count <= self.0.len() / size => Ok(count),
            _ => Err(Error::Protocol(format!("{count} entries do not fit the {} bytes left", self.0.len()))),
        }
    }

    pub fn count16(&mut self, size: usize) -> Result<usize> {
        let count = self.i16()?;
        self.count(count.into(), size)
    }

    pub fn count32(&mut self, size: usize) -> Result<usize> {
        let count = self.i32()?;
        self.count(count, size)
    }

    pub fn headers(&mut self) -> Result<Vec<Header>> {
        (0..self.count32(8)?)
            .map(|_| Ok(Header { key: text(&self.blob()?.unwrap_or_default())?, value: self.blob()? }))
            .collect()
    }
}

fn text(bytes: &[u8]) -> Result<String> {
    String::from_utf8(bytes.to_vec()).map_err(|_| Error::Protocol("a string that is not UTF-8".into()))
}

/// Reads an LZ4 block behind its original size, which a frame with the `Compressed` flag carries.
pub(crate) fn decompress(payload: Bytes) -> Result<Bytes> {
    let mut reader = Reader(payload);
    let size = reader.i32()?;
    let block = reader.0;
    // A block is at most 255 times as large as it was; more is not worth allocating for.
    let size = usize::try_from(size)
        .ok()
        .filter(|size| *size <= MAX_PAYLOAD && *size <= 255 * block.len() + 64)
        .ok_or_else(|| Error::Protocol(format!("a compressed payload of {} bytes claims {size}", block.len())))?;
    let damaged = |what: String| Error::Protocol(format!("a damaged LZ4 block: {what}"));
    let out = lz4_flex::block::decompress(&block, size).map_err(|error| damaged(error.to_string()))?;
    if out.len() != size {
        return Err(damaged(format!("it has {} bytes and says {size}", out.len())));
    }
    Ok(out.into())
}

/// Kafka's hash of a key.
fn murmur2(data: &[u8]) -> u32 {
    const M: u32 = 0x5bd1_e995;
    let mut hash = 0x9747_b28c ^ data.len() as u32;
    let (words, rest) = data.split_at(data.len() & !3);
    for word in words.chunks_exact(4) {
        let mut k = u32::from_le_bytes([word[0], word[1], word[2], word[3]]).wrapping_mul(M);
        k ^= k >> 24;
        hash = hash.wrapping_mul(M) ^ k.wrapping_mul(M);
    }
    if !rest.is_empty() {
        for (i, byte) in rest.iter().enumerate() {
            hash ^= u32::from(*byte) << (8 * i);
        }
        hash = hash.wrapping_mul(M);
    }
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(M);
    hash ^ hash >> 15
}

/// The partition Kafka's own clients choose for a key.
pub(crate) fn partition_of(key: &[u8], partitions: i32) -> i32 {
    (murmur2(key) & 0x7fff_ffff) as i32 % partitions
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_hash_of_a_key_is_kafkas() {
        // From UtilsTest of Apache Kafka.
        for (key, expected) in [
            ("21", -973_932_308),
            ("foobar", -790_332_482),
            ("a-little-bit-long-string", -985_981_536),
            ("a-little-bit-longer-string", -1_486_304_829),
            ("lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8", -58_897_971),
            ("abc", 479_470_107),
        ] {
            assert_eq!(murmur2(key.as_bytes()) as i32, expected, "{key}");
            assert_eq!(partition_of(key.as_bytes(), 7), (expected & 0x7fff_ffff) % 7);
        }
    }

    #[test]
    fn blobs_and_headers_tell_none_from_empty() {
        let headers = vec![
            Header { key: "a".into(), value: None },
            Header { key: "b".into(), value: Some(Bytes::new()) },
            Header { key: "a".into(), value: Some("1".into()) },
        ];
        let payload = Writer::new().no_string().string("příliš").blob(None).blob(Some(b"")).headers(&headers);
        let mut reader = Reader(payload.finish().unwrap());
        assert_eq!(reader.string().unwrap(), "");
        assert_eq!(reader.string().unwrap(), "příliš");
        assert_eq!(reader.blob().unwrap(), None);
        assert_eq!(reader.blob().unwrap(), Some(Bytes::new()));
        assert_eq!(reader.headers().unwrap(), headers);
        assert!(reader.0.is_empty());
    }

    #[test]
    fn what_does_not_fit_is_refused() {
        assert!(matches!(Writer::new().string(&"x".repeat(0x8000)).finish(), Err(Error::Invalid(_))));
        assert!(matches!(Writer::new().count16(0x8000).finish(), Err(Error::Invalid(_))));
        assert!(matches!(Reader(Bytes::from_static(b"\0\x05ab")).string(), Err(Error::Protocol(_))));
        assert!(matches!(Reader(Bytes::from_static(b"\0\x01\xff")).string(), Err(Error::Protocol(_))));
        assert!(matches!(Reader(Bytes::from_static(b"\x7f\xff\xff\xff")).count32(8), Err(Error::Protocol(_))));
        assert!(matches!(Reader(Bytes::from_static(b"\xff\xff\xff\xff")).count32(8), Err(Error::Protocol(_))));
    }

    #[test]
    fn an_lz4_block_is_decompressed() {
        let text = "surgewave ".repeat(1000);
        let mut payload = BytesMut::new();
        payload.put_i32(text.len() as i32);
        payload.put_slice(&lz4_flex::block::compress(text.as_bytes()));
        assert_eq!(decompress(payload.freeze()).unwrap(), text);
        // A match that overlaps itself, by hand: "ab", ten bytes from two back, "end".
        assert_eq!(decompress(Bytes::from_static(b"\0\0\0\x0f\x26ab\x02\0\x30end")).unwrap(), "ababababababend");
    }

    #[test]
    fn a_damaged_lz4_block_is_an_error() {
        for payload in [
            &b""[..],
            b"\0\0\0\x05",
            b"\0\0\0\x05\x50he",
            b"\0\0\0\x05\x10a\0\0",
            b"\0\0\0\x05\x10a\x05\0",
            b"\0\0\0\x05\x10a\x01",
            b"\0\0\0\x05\xf0",
            b"\0\0\0\x06\x50hello",
            b"\0\0\0\x04\x50hello",
            b"\xff\xff\xff\xff\x50hello",
            b"\x06\x40\0\0\x50hello",
            b"\x7f\xff\xff\xff\x50hello",
        ] {
            assert!(matches!(decompress(Bytes::copy_from_slice(payload)), Err(Error::Protocol(_))), "{payload:?}");
        }
    }
}
