use super::{Body, Frame, ReaderBody, SizeHint, TrailerHint};
use bytes::BytesMut;
use karmaio::{
    buf::{BufResult, IoBufMut},
    fs::File,
    io::{AsyncRead, AsyncReadAt},
};
use std::io;

/// The default maximum bytes read per frame.
const DEFAULT_CHUNK: usize = 16 * 1024;

/// A supplied file streamed positionally within a byte extent.
///
/// Reads start at the configured offset and use bounded 16 KiB chunks by
/// default, independent of the file descriptor's seek position. Exact remaining
/// length is advertised and trailers are absent. Growth beyond the extent is
/// ignored; EOF before the extent boundary is `UnexpectedEof`. This is a length
/// snapshot, not a snapshot of file contents: concurrent writes may change bytes
/// within it. Frame waits retain the same owned-reader operation machinery as
/// [`ReaderBody`]. File acquisition, paths, routing, permissions, MIME types,
/// and ranges remain application policy. Reading and metadata require an active
/// Karmaio runtime.
pub struct FileBody {
    reader: ReaderBody<PositionalFile>,
    end_offset: u64,
    remaining: u64,
    chunk_size: usize,
    done: bool,
}

impl std::fmt::Debug for FileBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileBody")
            .field("remaining", &self.remaining)
            .field("chunk_size", &self.chunk_size)
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

/// A file recovered after cancellation and settlement of its retained read.
#[non_exhaustive]
pub struct FileParts {
    /// The originally supplied file, with its descriptor seek position untouched.
    pub file: File,
    /// The file offset where the body ends: the metadata length for
    /// [`FileBody::new`], or `offset + length` for [`FileBody::from_range`].
    pub end_offset: u64,
    /// Next positional offset after successful reads, including raced completion.
    pub offset: u64,
    /// The pending read's initialized bytes, or an empty idle cache.
    pub buffer: BytesMut,
    /// Validated pending-read result, or `None` when no operation was retained.
    pub result: Option<io::Result<usize>>,
}

impl std::fmt::Debug for FileParts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileParts")
            .field("offset", &self.offset)
            .field("end_offset", &self.end_offset)
            .field("buffered", &self.buffer.len())
            .field("result", &self.result)
            .finish_non_exhaustive()
    }
}

impl FileBody {
    /// Snapshot a supplied file's metadata length and stream from offset zero.
    ///
    /// # Errors
    /// Returns the original metadata error. On failure the supplied file is dropped.
    pub async fn new(file: File) -> io::Result<Self> {
        let length = file.metadata().await?.len();
        Self::from_range(file, 0, length)
    }

    /// Stream `length` bytes starting at `offset` without querying metadata.
    ///
    /// The caller owns the range decision (for example, an HTTP byte range). The
    /// body ends after `length` bytes; a short read before that boundary is
    /// `UnexpectedEof`. The caller must ensure the range is within the file at
    /// the time of the read.
    ///
    /// # Errors
    /// Returns `InvalidInput` if `offset + length` overflows `u64`.
    pub fn from_range(file: File, offset: u64, length: u64) -> io::Result<Self> {
        let end = offset
            .checked_add(length)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "file body extent overflow"))?;
        let reader = ReaderBody::new(PositionalFile { file, offset }).with_chunk_size(DEFAULT_CHUNK);
        Ok(Self {
            reader,
            end_offset: end,
            remaining: length,
            chunk_size: DEFAULT_CHUNK,
            done: false,
        })
    }

    /// Sets the maximum bytes read per frame.
    ///
    /// # Panics
    /// Panics if `chunk_size` is zero or greater than `isize::MAX`.
    pub fn with_chunk_size(mut self, chunk_size: usize) -> Self {
        self.reader = self.reader.with_chunk_size(chunk_size);
        self.chunk_size = chunk_size;
        self
    }

    /// Cancel and settle a retained positional read and recover the supplied file.
    /// A raced successful completion advances `offset` and preserves its bytes.
    /// No further read, drain, sync, or close operation is performed. Keep driving
    /// this future until it returns to certify settlement.
    pub async fn into_parts(self) -> FileParts {
        let parts = self.reader.into_parts().await;
        FileParts {
            file: parts.reader.file,
            offset: parts.reader.offset,
            end_offset: self.end_offset,
            buffer: parts.buffer,
            result: parts.result,
        }
    }
}
impl Body for FileBody {
    type Data = BytesMut;
    type Error = io::Error;
    async fn next_frame(&mut self) -> io::Result<Option<Frame<BytesMut>>> {
        if self.done {
            return Ok(None);
        }
        if self.remaining == 0 {
            self.done = true;
            return Ok(None);
        }
        let width = self.remaining.min(self.chunk_size as u64) as usize;
        match self.reader.next_chunk(width).await {
            Ok(Some(buffer)) => {
                self.remaining -= buffer.len() as u64;
                Ok(Some(Frame::data(buffer)))
            }
            Ok(None) => {
                self.done = true;
                Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "file ended before its body length snapshot",
                ))
            }
            Err(error) => {
                self.done = true;
                Err(error)
            }
        }
    }
    #[inline]
    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(if self.done { 0 } else { self.remaining })
    }
    #[inline]
    fn trailer_hint(&self) -> TrailerHint {
        TrailerHint::None
    }
    #[inline]
    fn is_end_stream(&self) -> bool {
        self.done || self.remaining == 0
    }
    #[inline]
    fn recycle(&mut self, data: BytesMut) {
        self.reader.recycle(data);
    }
}
struct PositionalFile {
    file: File,
    offset: u64,
}
impl AsyncRead for PositionalFile {
    async fn read<B: IoBufMut>(&mut self, buffer: B) -> BufResult<usize, B> {
        let (result, buffer) = self.file.read_at(buffer, self.offset).await.into_parts();
        let result = result.and_then(|count| {
            self.offset = self
                .offset
                .checked_add(count as u64)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "file body offset overflow"))?;
            Ok(count)
        });
        BufResult(result, buffer)
    }
}
