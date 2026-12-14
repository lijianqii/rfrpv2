#![no_main]

use libfuzzer_sys::fuzz_target;
use rfrp_common::config::CompressionLevel;
use rfrp_common::util::compression::CompressedStream;
use std::sync::OnceLock;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::runtime::{Builder, Runtime};

fn runtime() -> &'static Runtime {
    static RT: OnceLock<Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime")
    })
}

fuzz_target!(|data: &[u8]| {
    // 压缩块解码入口：任意字节都不得 panic。
    runtime().block_on(async {
        let (mut sender, receiver) = tokio::io::duplex(data.len().saturating_add(1));
        if sender.write_all(data).await.is_err() {
            return;
        }
        drop(sender);
        let mut stream = CompressedStream::new(receiver, CompressionLevel::Low);
        let mut out = Vec::new();
        let _ = stream.read_to_end(&mut out).await;
    });
});
