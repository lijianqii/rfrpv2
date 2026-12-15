//! 工作连接分块压缩流。
//!
//! 仅在 TCP/UDP 代理启用压缩时使用。线格式：
//!
//! ```text
//! +--------+----------+----------+------------------+
//! | flags  | raw_len  | data_len | data             |
//! | 1 byte | 4 bytes  | 4 bytes  | data_len bytes   |
//! +--------+----------+----------+------------------+
//! ```
//!
//! `flags` bit0 = 1 表示 data 为 raw deflate 压缩数据；0 表示原始数据。
//! 压缩后不比原始小时回退为原始块，避免小包/不可压缩数据膨胀。
//! `raw_len` 上限为 [`COMPRESSION_BLOCK_SIZE`]，解压输出严格按该值校验，
//! 因此不会出现无界解压。

use std::io::{self, Read, Write};
use std::pin::Pin;
use std::task::{ready, Context, Poll};

use bytes::BytesMut;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::OwnedSemaphorePermit;

use crate::config::CompressionLevel;
use crate::constants::{COMPRESSION_BLOCK_SIZE, COMPRESSION_HEADER_LEN};
use crate::error::{protocol, Result};
use crate::util::stream::BoxedStream;

const FLAG_COMPRESSED: u8 = 0x01;

#[cfg(test)]
thread_local! {
    // 仅测试使用：注入一次编码失败，验证 flush/shutdown 的错误传播分支。
    static FAIL_NEXT_ENCODE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// 把工作连接包装为分块压缩流。`level == 0` 时原样返回。
pub fn maybe_compress<S>(stream: S, level: u8) -> Result<BoxedStream>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    maybe_compress_with_permit(stream, level, None)
}

/// 同 [`maybe_compress`]，但允许传入全局压缩连接配额；流 drop 时自动归还。
pub fn maybe_compress_with_permit<S>(
    stream: S,
    level: u8,
    permit: Option<OwnedSemaphorePermit>,
) -> Result<BoxedStream>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let level = CompressionLevel::from_wire(level)
        .ok_or_else(|| protocol(format!("unsupported compression level {level}")))?;
    if level == CompressionLevel::Off {
        drop(permit);
        Ok(Box::new(stream))
    } else {
        Ok(Box::new(CompressedStream::with_permit(
            stream, level, permit,
        )))
    }
}

/// 分块压缩流（读、写各自独立状态，无需 `tokio::io::split`）。
pub struct CompressedStream<S> {
    inner: S,
    level: CompressionLevel,
    /// 待压缩的原始数据。
    write_buf: Vec<u8>,
    /// 已压缩但尚未完全写入 inner 的块。
    pending: Option<(Vec<u8>, usize)>,
    /// 从 inner 读入、尚未解析的字节。
    in_buf: BytesMut,
    /// 当前已解压块的剩余数据。
    out_buf: Vec<u8>,
    out_pos: usize,
    /// 服务端全局压缩连接配额；drop 时自动归还。
    _permit: Option<OwnedSemaphorePermit>,
}

impl<S: AsyncWrite + Unpin> CompressedStream<S> {
    pub fn new(inner: S, level: CompressionLevel) -> Self {
        Self::with_permit(inner, level, None)
    }

    /// 带全局配额的构造器；`permit` 的生命周期与本流一致。
    pub fn with_permit(
        inner: S,
        level: CompressionLevel,
        permit: Option<OwnedSemaphorePermit>,
    ) -> Self {
        debug_assert_ne!(level, CompressionLevel::Off);
        Self {
            inner,
            level,
            write_buf: Vec::with_capacity(COMPRESSION_BLOCK_SIZE),
            pending: None,
            in_buf: BytesMut::with_capacity(COMPRESSION_BLOCK_SIZE * 2),
            out_buf: Vec::new(),
            out_pos: 0,
            _permit: permit,
        }
    }

    fn poll_pending(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while let Some((block, pos)) = self.pending.as_mut() {
            match Pin::new(&mut self.inner).poll_write(cx, &block[*pos..]) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "compressed block write returned zero",
                    )));
                }
                Poll::Ready(Ok(n)) => {
                    *pos += n;
                    if *pos == block.len() {
                        self.pending = None;
                    }
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
        Poll::Ready(Ok(()))
    }

    fn flush_write_buf(&mut self) -> io::Result<()> {
        if self.write_buf.is_empty() {
            return Ok(());
        }
        let data = std::mem::take(&mut self.write_buf);
        let block = encode_block(&data, self.level)?;
        self.write_buf = Vec::with_capacity(COMPRESSION_BLOCK_SIZE);
        self.pending = Some((block, 0));
        Ok(())
    }
}

impl<S> AsyncRead for CompressedStream<S>
where
    S: AsyncRead + Unpin,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let this = self.get_mut();
        loop {
            if this.out_pos < this.out_buf.len() {
                let n = (this.out_buf.len() - this.out_pos).min(buf.remaining());
                buf.put_slice(&this.out_buf[this.out_pos..this.out_pos + n]);
                this.out_pos += n;
                if this.out_pos == this.out_buf.len() {
                    this.out_buf.clear();
                    this.out_pos = 0;
                }
                return Poll::Ready(Ok(()));
            }

            if this.in_buf.len() >= COMPRESSION_HEADER_LEN {
                let flags = this.in_buf[0];
                let raw_len = u32::from_be_bytes([
                    this.in_buf[1],
                    this.in_buf[2],
                    this.in_buf[3],
                    this.in_buf[4],
                ]) as usize;
                let data_len = u32::from_be_bytes([
                    this.in_buf[5],
                    this.in_buf[6],
                    this.in_buf[7],
                    this.in_buf[8],
                ]) as usize;
                if flags & !FLAG_COMPRESSED != 0
                    || raw_len > COMPRESSION_BLOCK_SIZE
                    || data_len > COMPRESSION_BLOCK_SIZE
                {
                    return Poll::Ready(Err(invalid_data("invalid compression block header")));
                }
                if this.in_buf.len() >= COMPRESSION_HEADER_LEN + data_len {
                    let frame = this.in_buf.split_to(COMPRESSION_HEADER_LEN + data_len);
                    let payload = &frame[COMPRESSION_HEADER_LEN..];
                    this.out_buf = match decode_block(flags, raw_len, payload) {
                        Ok(v) => v,
                        Err(e) => return Poll::Ready(Err(e)),
                    };
                    this.out_pos = 0;
                    continue;
                }
            }

            let mut tmp = [0u8; 8192];
            let mut read_buf = ReadBuf::new(&mut tmp);
            match Pin::new(&mut this.inner).poll_read(cx, &mut read_buf) {
                Poll::Ready(Ok(())) => {
                    let filled = read_buf.filled();
                    if filled.is_empty() {
                        if this.in_buf.is_empty() {
                            return Poll::Ready(Ok(()));
                        }
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "truncated compressed block",
                        )));
                    }
                    this.in_buf.extend_from_slice(filled);
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl<S> AsyncWrite for CompressedStream<S>
where
    S: AsyncWrite + Unpin,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let this = self.get_mut();
        loop {
            if this.pending.is_some() {
                match ready!(this.poll_pending(cx)) {
                    Ok(()) => {}
                    Err(e) => return Poll::Ready(Err(e)),
                }
            }

            let space = COMPRESSION_BLOCK_SIZE.saturating_sub(this.write_buf.len());
            if space == 0 {
                if let Err(e) = this.flush_write_buf() {
                    return Poll::Ready(Err(e));
                }
                continue;
            }
            let n = space.min(buf.len());
            this.write_buf.extend_from_slice(&buf[..n]);
            return Poll::Ready(Ok(n));
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        // 先写完已有 pending 块，避免 flush_write_buf 覆盖尚未写完的数据。
        match ready!(this.poll_pending(cx)) {
            Ok(()) => {}
            Err(e) => return Poll::Ready(Err(e)),
        }
        if let Err(e) = this.flush_write_buf() {
            return Poll::Ready(Err(e));
        }
        match ready!(this.poll_pending(cx)) {
            Ok(()) => {}
            Err(e) => return Poll::Ready(Err(e)),
        }
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match ready!(this.poll_pending(cx)) {
            Ok(()) => {}
            Err(e) => return Poll::Ready(Err(e)),
        }
        if let Err(e) = this.flush_write_buf() {
            return Poll::Ready(Err(e));
        }
        match ready!(this.poll_pending(cx)) {
            Ok(()) => {}
            Err(e) => return Poll::Ready(Err(e)),
        }
        match ready!(Pin::new(&mut this.inner).poll_flush(cx)) {
            Ok(()) => {}
            Err(e) => return Poll::Ready(Err(e)),
        }
        Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

fn encode_block(data: &[u8], level: CompressionLevel) -> io::Result<Vec<u8>> {
    #[cfg(test)]
    if FAIL_NEXT_ENCODE.with(|flag| flag.replace(false)) {
        return Err(io::Error::other("injected encode failure"));
    }
    let mut encoder = flate2::write::DeflateEncoder::new(
        Vec::with_capacity(data.len()),
        flate2::Compression::new(match level {
            CompressionLevel::Low => 1,
            CompressionLevel::Medium => 6,
            CompressionLevel::High => 9,
            CompressionLevel::Off => 1,
        }),
    );
    encoder.write_all(data)?;
    let compressed = encoder.finish()?;
    if compressed.len() < data.len() {
        let mut block = Vec::with_capacity(COMPRESSION_HEADER_LEN + compressed.len());
        block.push(FLAG_COMPRESSED);
        block.extend_from_slice(&(data.len() as u32).to_be_bytes());
        block.extend_from_slice(&(compressed.len() as u32).to_be_bytes());
        block.extend_from_slice(&compressed);
        Ok(block)
    } else {
        let mut block = Vec::with_capacity(COMPRESSION_HEADER_LEN + data.len());
        block.push(0);
        block.extend_from_slice(&(data.len() as u32).to_be_bytes());
        block.extend_from_slice(&(data.len() as u32).to_be_bytes());
        block.extend_from_slice(data);
        Ok(block)
    }
}

fn decode_block(flags: u8, raw_len: usize, data: &[u8]) -> io::Result<Vec<u8>> {
    if flags & FLAG_COMPRESSED == 0 {
        if data.len() != raw_len {
            return Err(invalid_data("raw block length mismatch"));
        }
        return Ok(data.to_vec());
    }
    let decoder = flate2::read::DeflateDecoder::new(data);
    let mut out = Vec::with_capacity(raw_len);
    decoder
        .take(raw_len as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|e| invalid_data(format!("deflate error: {e}")))?;
    if out.len() != raw_len {
        return Err(invalid_data("decompressed block length mismatch"));
    }
    Ok(out)
}

fn invalid_data(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::sync::Arc;
    use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt};
    use tokio::sync::Semaphore;

    fn header(flags: u8, raw_len: u32, data_len: u32) -> [u8; COMPRESSION_HEADER_LEN] {
        let mut h = [0u8; COMPRESSION_HEADER_LEN];
        h[0] = flags;
        h[1..5].copy_from_slice(&raw_len.to_be_bytes());
        h[5..9].copy_from_slice(&data_len.to_be_bytes());
        h
    }

    fn deflate(data: &[u8]) -> Vec<u8> {
        let mut encoder =
            flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::new(6));
        encoder.write_all(data).unwrap();
        encoder.finish().unwrap()
    }

    async fn decode_wire(
        flags: u8,
        raw_len: u32,
        data_len: u32,
        payload: &[u8],
    ) -> io::Result<Vec<u8>> {
        let (mut raw_writer, raw_reader) = duplex(COMPRESSION_BLOCK_SIZE + 1024);
        raw_writer
            .write_all(&header(flags, raw_len, data_len))
            .await
            .unwrap();
        raw_writer.write_all(payload).await.unwrap();
        drop(raw_writer);
        let mut reader = CompressedStream::new(raw_reader, CompressionLevel::Low);
        let mut out = Vec::new();
        reader.read_to_end(&mut out).await?;
        Ok(out)
    }

    async fn roundtrip(data: &[u8], level: CompressionLevel) {
        let (a, b) = duplex(256 * 1024);
        let mut writer = CompressedStream::new(a, level);
        let mut reader = CompressedStream::new(b, level);
        let payload = data.to_vec();
        let writer_task = tokio::spawn(async move {
            writer.write_all(&payload).await.unwrap();
            writer.shutdown().await.unwrap();
        });
        let mut got = Vec::new();
        reader.read_to_end(&mut got).await.unwrap();
        assert_eq!(got, data);
        writer_task.await.unwrap();
    }

    #[tokio::test]
    async fn roundtrip_levels() {
        let text = b"hello compression ".repeat(4096);
        for level in [
            CompressionLevel::Low,
            CompressionLevel::Medium,
            CompressionLevel::High,
        ] {
            roundtrip(&text, level).await;
        }
    }

    #[tokio::test]
    async fn exact_block_boundaries_roundtrip() {
        for len in [COMPRESSION_BLOCK_SIZE, COMPRESSION_BLOCK_SIZE + 1] {
            let data = vec![b'a'; len];
            roundtrip(&data, CompressionLevel::Medium).await;
        }
    }

    #[tokio::test]
    async fn tiny_inner_buffers_and_partial_reads_roundtrip() {
        let data = b"backpressure payload ".repeat(2048);
        let (a, b) = duplex(1);
        let mut writer = CompressedStream::new(a, CompressionLevel::Medium);
        let mut reader = CompressedStream::new(b, CompressionLevel::Medium);
        let payload = data.clone();
        let writer_task = tokio::spawn(async move {
            writer.write_all(&payload).await.unwrap();
            writer.shutdown().await.unwrap();
        });
        let mut got = Vec::new();
        loop {
            let mut buf = [0u8; 7];
            match reader.read(&mut buf).await.unwrap() {
                0 => break,
                n => got.extend_from_slice(&buf[..n]),
            }
        }
        assert_eq!(got, data);
        writer_task.await.unwrap();
    }

    #[test]
    fn raw_fallback_for_tiny_block() {
        let block = encode_block(b"x", CompressionLevel::Low).unwrap();
        assert_eq!(block[0], 0, "tiny payload must use raw block");
        assert_eq!(
            u32::from_be_bytes([block[1], block[2], block[3], block[4]]),
            1
        );
        assert_eq!(
            u32::from_be_bytes([block[5], block[6], block[7], block[8]]),
            1
        );
        assert_eq!(&block[COMPRESSION_HEADER_LEN..], b"x");
    }

    #[tokio::test]
    async fn truncated_payload_is_rejected() {
        let err = decode_wire(0, 4, 4, b"ab").await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn oversized_data_len_is_rejected() {
        let err = decode_wire(0, 0, (COMPRESSION_BLOCK_SIZE as u32) + 1, b"")
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn raw_block_length_mismatch_is_rejected() {
        let err = decode_wire(0, 4, 5, b"abcde").await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn decompressed_length_mismatch_is_rejected() {
        let compressed = deflate(b"hello");
        let err = decode_wire(1, 4, compressed.len() as u32, &compressed)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn invalid_deflate_payload_is_rejected() {
        let err = decode_wire(1, 16, 3, &[0xff, 0xff, 0xff])
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn trailing_garbage_after_block_is_rejected() {
        let err = decode_wire(0, 1, 1, b"a\xff").await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn compression_permit_is_released_on_drop() {
        let sem = Arc::new(Semaphore::new(1));
        let permit = sem.clone().try_acquire_owned().unwrap();
        let (stream, _peer) = duplex(64);
        let compressed = maybe_compress_with_permit(stream, 1, Some(permit)).unwrap();
        assert_eq!(sem.available_permits(), 0);
        drop(compressed);
        assert_eq!(sem.available_permits(), 1);
    }

    #[tokio::test]
    async fn flush_small_write_is_visible() {
        let (a, b) = duplex(4096);
        let mut writer = CompressedStream::new(a, CompressionLevel::Medium);
        let mut reader = CompressedStream::new(b, CompressionLevel::Medium);
        writer.write_all(b"ping").await.unwrap();
        writer.flush().await.unwrap();
        let mut got = [0u8; 4];
        reader.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"ping");
    }

    #[tokio::test]
    async fn corrupted_header_is_rejected() {
        let (mut raw_writer, raw_reader) = duplex(4096);
        raw_writer
            .write_all(&[0x02, 0, 0, 0, 1, 0, 0, 0, 0])
            .await
            .unwrap();
        drop(raw_writer);
        let mut reader = CompressedStream::new(raw_reader, CompressionLevel::Low);
        let mut out = Vec::new();
        assert!(reader.read_to_end(&mut out).await.is_err());
    }

    #[tokio::test]
    async fn oversized_raw_len_is_rejected() {
        let (mut raw_writer, raw_reader) = duplex(4096);
        let mut header = [0u8; COMPRESSION_HEADER_LEN];
        header[1..5].copy_from_slice(&((COMPRESSION_BLOCK_SIZE as u32) + 1).to_be_bytes());
        raw_writer.write_all(&header).await.unwrap();
        raw_writer.flush().await.unwrap();
        let mut reader = CompressedStream::new(raw_reader, CompressionLevel::Low);
        let mut out = Vec::new();
        assert!(reader.read_to_end(&mut out).await.is_err());
    }

    struct ZeroWriter;

    impl tokio::io::AsyncWrite for ZeroWriter {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            std::task::Poll::Ready(Ok(0))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    struct FailingWriter;

    impl tokio::io::AsyncWrite for FailingWriter {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            std::task::Poll::Ready(Err(io::Error::other("boom")))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn inner_write_zero_is_error() {
        let mut writer = CompressedStream::new(ZeroWriter, CompressionLevel::Low);
        writer.write_all(b"x").await.unwrap();
        let err = writer.flush().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WriteZero);
    }

    #[tokio::test]
    async fn inner_write_error_is_propagated() {
        let mut writer = CompressedStream::new(FailingWriter, CompressionLevel::Low);
        writer.write_all(b"x").await.unwrap();
        let err = writer.flush().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
    }

    struct ErrorIo;

    impl tokio::io::AsyncRead for ErrorIo {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Err(io::Error::other("read")))
        }
    }

    impl tokio::io::AsyncWrite for ErrorIo {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            std::task::Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    struct FlushErrorWriter;

    impl tokio::io::AsyncWrite for FlushErrorWriter {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            std::task::Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Err(io::Error::other("flush")))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn invalid_compression_level_is_rejected() {
        let (stream, _peer) = duplex(64);
        assert!(maybe_compress(stream, 4).is_err());
    }

    #[tokio::test]
    async fn off_level_returns_raw_stream_without_permit() {
        let (stream, _peer) = duplex(64);
        let raw = maybe_compress(stream, 0).unwrap();
        drop(raw);
    }

    #[tokio::test]
    async fn encode_failure_in_poll_write_is_propagated() {
        let mut writer = CompressedStream::new(ZeroWriter, CompressionLevel::Low);
        writer.write_buf = vec![0; COMPRESSION_BLOCK_SIZE];
        FAIL_NEXT_ENCODE.with(|flag| flag.set(true));
        let err = writer.write_all(b"x").await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
    }

    #[tokio::test]
    async fn encode_failure_in_flush_is_propagated() {
        let mut writer = CompressedStream::new(ZeroWriter, CompressionLevel::Low);
        writer.write_buf = vec![0; 1];
        FAIL_NEXT_ENCODE.with(|flag| flag.set(true));
        let err = writer.flush().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
    }

    #[tokio::test]
    async fn encode_failure_in_shutdown_is_propagated() {
        let mut writer = CompressedStream::new(ZeroWriter, CompressionLevel::Low);
        writer.write_buf = vec![0; 1];
        FAIL_NEXT_ENCODE.with(|flag| flag.set(true));
        let err = writer.shutdown().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
    }

    #[tokio::test]
    async fn zero_length_read_and_write_are_noops() {
        let (a, _b) = duplex(64);
        let mut stream = CompressedStream::new(a, CompressionLevel::Low);
        let mut empty = [];
        let mut read_buf = tokio::io::ReadBuf::new(&mut empty);
        let read =
            std::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_read(cx, &mut read_buf))
                .await;
        assert!(read.is_ok());

        let n = std::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_write(cx, &[]))
            .await
            .unwrap();
        assert_eq!(n, 0);
    }

    #[tokio::test]
    async fn inner_read_error_is_propagated() {
        let mut stream = CompressedStream::new(ErrorIo, CompressionLevel::Low);
        let mut out = Vec::new();
        let err = stream.read_to_end(&mut out).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
    }

    #[tokio::test]
    async fn poll_write_pending_error_is_propagated() {
        let mut writer = CompressedStream::new(ZeroWriter, CompressionLevel::Low);
        let data = vec![b'x'; COMPRESSION_BLOCK_SIZE + 1];
        let err = writer.write_all(&data).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WriteZero);
    }

    #[tokio::test]
    async fn poll_flush_pending_error_is_propagated() {
        let mut writer = CompressedStream::new(FailingWriter, CompressionLevel::Low);
        writer.pending = Some((vec![1, 2, 3], 0));
        let err = writer.flush().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
    }

    #[tokio::test]
    async fn poll_shutdown_pending_error_is_propagated() {
        let mut writer = CompressedStream::new(FailingWriter, CompressionLevel::Low);
        writer.pending = Some((vec![1, 2, 3], 0));
        let err = writer.shutdown().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
    }

    #[tokio::test]
    async fn poll_shutdown_write_error_is_propagated() {
        let mut writer = CompressedStream::new(FailingWriter, CompressionLevel::Low);
        writer.write_all(b"x").await.unwrap();
        let err = writer.shutdown().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
    }

    #[tokio::test]
    async fn poll_shutdown_inner_flush_error_is_propagated() {
        let mut writer = CompressedStream::new(FlushErrorWriter, CompressionLevel::Low);
        let err = writer.shutdown().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
    }

    #[test]
    fn encode_block_off_level_is_supported() {
        let block = encode_block(b"hello", CompressionLevel::Off).unwrap();
        assert_eq!(block[0], 0, "small block should take raw fallback");
        assert_eq!(&block[COMPRESSION_HEADER_LEN..], b"hello");
    }

    #[test]
    fn level_wire_roundtrip() {
        for level in [
            CompressionLevel::Off,
            CompressionLevel::Low,
            CompressionLevel::Medium,
            CompressionLevel::High,
        ] {
            assert_eq!(CompressionLevel::from_wire(level.wire()), Some(level));
            assert_eq!(level.as_str(), level.as_str());
        }
        assert!(CompressionLevel::from_wire(4).is_none());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn decode_block_output_is_bounded(
            flags in any::<u8>(),
            raw_len in 0usize..=(COMPRESSION_BLOCK_SIZE * 2),
            data in prop::collection::vec(any::<u8>(), 0..=4096),
        ) {
            if let Ok(out) = decode_block(flags, raw_len, &data) {
                prop_assert!(raw_len <= COMPRESSION_BLOCK_SIZE);
                prop_assert_eq!(out.len(), raw_len);
            }
        }

        #[test]
        fn encode_decode_roundtrip(
            data in prop::collection::vec(any::<u8>(), 0..=COMPRESSION_BLOCK_SIZE),
        ) {
            for level in [
                CompressionLevel::Low,
                CompressionLevel::Medium,
                CompressionLevel::High,
            ] {
                let block = encode_block(&data, level).unwrap();
                let flags = block[0];
                let raw_len = u32::from_be_bytes([block[1], block[2], block[3], block[4]]);
                let data_len = u32::from_be_bytes([block[5], block[6], block[7], block[8]]);
                prop_assert_eq!(block.len(), COMPRESSION_HEADER_LEN + data_len as usize);
                let out = decode_block(flags, raw_len as usize, &block[COMPRESSION_HEADER_LEN..])
                    .unwrap();
                prop_assert_eq!(&out, &data);
            }
        }
    }
}
