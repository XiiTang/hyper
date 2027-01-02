#![cfg(all(feature = "client", feature = "http2"))]
//! `keep_alive_reads` on a paused clock, which moves only once every task
//! waits. The peer writes raw frames and never acknowledges a PING by itself.

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::body::Incoming;
use hyper::{Request, Response};
use tokio::io::{
    AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf, WriteHalf,
};
use tokio::time::{advance, sleep, Instant};

#[allow(dead_code)]
#[path = "../benches/support/tokiort.rs"]
mod tokiort;
use tokiort::{TokioExecutor, TokioIo, TokioTimer};

const INTERVAL: u64 = 10;
const TIMEOUT: u64 = 20;
const HEADERS: u8 = 1;
const PING: u8 = 6;
const ACK: u8 = 1;

/// Counts what hyper reads, as the option asks of the transport.
struct Counted {
    io: DuplexStream,
    received: Arc<AtomicU64>,
}

impl AsyncRead for Counted {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.io).poll_read(cx, buf);
        let read = buf.filled().len() - before;
        self.received.fetch_add(read as u64, Ordering::Relaxed);
        polled
    }
}

impl AsyncWrite for Counted {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

type Pings = Arc<Mutex<Vec<(u64, [u8; 8])>>>;

struct Exchange {
    start: Instant,
    peer: WriteHalf<DuplexStream>,
    /// When each PING arrived, in seconds, with its payload.
    pings: Pings,
    response: Response<Incoming>,
    /// Keeps the connection from shutting down as unused.
    _client: hyper::client::conn::http2::SendRequest<Empty<Bytes>>,
    /// When the connection ended, in seconds, and whether as a timeout.
    ended: tokio::task::JoinHandle<(u64, bool)>,
}

fn frame(kind: u8, flags: u8, stream: u8, payload: &[u8]) -> Vec<u8> {
    let len = payload.len();
    let mut frame = vec![0, (len >> 8) as u8, len as u8, kind, flags, 0, 0, 0, stream];
    frame.extend_from_slice(payload);
    frame
}

/// A response whose head has arrived and whose body is open.
async fn exchange(counts_reads: bool) -> Exchange {
    let start = Instant::now();
    let (io, peer) = tokio::io::duplex(1 << 16);
    let (mut reader, mut peer) = tokio::io::split(peer);
    let pings = Pings::default();
    let seen = pings.clone();
    let (requested, request_seen) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let mut requested = Some(requested);
        reader.read_exact(&mut [0; 24]).await.unwrap();
        loop {
            let mut head = [0; 9];
            if reader.read_exact(&mut head).await.is_err() {
                break;
            }
            let len = usize::from(head[1]) << 8 | usize::from(head[2]);
            let mut payload = vec![0; len];
            reader.read_exact(&mut payload).await.unwrap();
            if head[3] == HEADERS {
                requested.take().unwrap().send(()).unwrap();
            }
            if head[3] == PING && head[4] & ACK == 0 {
                let payload = payload.try_into().unwrap();
                seen.lock()
                    .unwrap()
                    .push((start.elapsed().as_secs(), payload));
            }
        }
    });
    peer.write_all(&frame(4, 0, 0, &[])).await.unwrap();

    let received = Arc::new(AtomicU64::new(0));
    let mut builder = hyper::client::conn::http2::Builder::new(TokioExecutor);
    builder
        .timer(TokioTimer)
        .keep_alive_interval(Duration::from_secs(INTERVAL))
        .keep_alive_timeout(Duration::from_secs(TIMEOUT));
    if counts_reads {
        builder.keep_alive_reads(received.clone());
    }
    let (mut client, connection) = builder
        .handshake(TokioIo::new(Counted { io, received }))
        .await
        .unwrap();
    let ended = tokio::spawn(async move {
        let error = connection.await.expect_err("keep-alive ends it");
        (start.elapsed().as_secs(), error.is_timeout())
    });
    let request = Request::get("http://example.com/")
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = tokio::spawn(client.send_request(request));
    request_seen.await.unwrap();
    // A complete head with `:status: 200`.
    peer.write_all(&frame(HEADERS, 4, 1, &[0x88])).await.unwrap();
    let response = response.await.unwrap().unwrap();
    assert_eq!(start.elapsed(), Duration::ZERO);
    Exchange {
        start,
        peer,
        pings,
        response,
        _client: client,
        ended,
    }
}

impl Exchange {
    async fn at(&self, second: u64) {
        tokio::time::sleep_until(self.start + Duration::from_secs(second)).await;
    }

    fn ping_times(&self) -> Vec<u64> {
        let pings = self.pings.lock().unwrap();
        pings.iter().map(|(at, _)| *at).collect()
    }
}

#[tokio::test(start_paused = true)]
async fn received_bytes_postpone_the_timeout_only_when_selected() {
    for (counts_reads, end) in [(true, 84 + TIMEOUT), (false, INTERVAL + TIMEOUT)] {
        let mut exchange = exchange(counts_reads).await;
        // One unfinished DATA frame, which no reader can take yet.
        let data = frame(0, 0, 1, &[7; 1000]);
        for (n, second) in [9, 24, 39, 54, 69, 84].into_iter().enumerate() {
            exchange.at(second).await;
            if exchange.ended.is_finished() {
                break;
            }
            exchange.peer.write_all(&data[n..n + 1]).await.unwrap();
        }
        // Without the option the interval follows what users took, at zero.
        let ping = if counts_reads {
            9 + INTERVAL
        } else {
            INTERVAL
        };
        assert_eq!((&mut exchange.ended).await.unwrap(), (end, true));
        assert_eq!(exchange.ping_times(), [ping]);
        assert!(exchange.response.body_mut().frame().await.unwrap().is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn taking_buffered_data_does_not_hide_a_silent_peer() {
    let mut exchange = exchange(true).await;
    for n in 0..20 {
        let data = frame(0, 0, 1, &[n; 100]);
        exchange.peer.write_all(&data).await.unwrap();
    }
    for n in 0..10 {
        sleep(Duration::from_secs(2)).await;
        let data = exchange.response.body_mut().frame().await.unwrap();
        assert_eq!(data.unwrap().into_data().unwrap(), vec![n; 100]);
    }
    let end = INTERVAL + TIMEOUT;
    assert_eq!((&mut exchange.ended).await.unwrap(), (end, true));
    assert_eq!(exchange.ping_times(), [INTERVAL]);
}

#[tokio::test(start_paused = true)]
async fn a_late_acknowledgement_restores_the_interval() {
    let mut exchange = exchange(true).await;
    let data = frame(0, 0, 1, &[7]);
    exchange.at(28).await;
    exchange.peer.write_all(&data).await.unwrap();
    exchange.at(45).await;
    // The interval has passed again since the data. No second PING goes out
    // while the first is unanswered.
    assert_eq!(exchange.ping_times(), [INTERVAL]);
    let payload = exchange.pings.lock().unwrap()[0].1;
    exchange
        .peer
        .write_all(&frame(PING, ACK, 0, &payload))
        .await
        .unwrap();
    let end = 45 + INTERVAL + TIMEOUT;
    assert_eq!((&mut exchange.ended).await.unwrap(), (end, true));
    assert_eq!(exchange.ping_times(), [INTERVAL, 45 + INTERVAL]);
}

#[tokio::test(start_paused = true)]
async fn a_byte_readable_at_the_deadline_counts() {
    let mut exchange = exchange(true).await;
    exchange.at(INTERVAL + TIMEOUT - 1).await;
    // Neither call lets the connection run before the clock has moved.
    exchange.peer.write_all(&[0]).await.unwrap();
    advance(Duration::from_secs(1)).await;
    let end = INTERVAL + TIMEOUT + TIMEOUT;
    assert_eq!(exchange.ended.await.unwrap(), (end, true));
}
