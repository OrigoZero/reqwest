//! What a request takes from a streamed body runs only as far ahead of its
//! peer as the client's send buffers let it: `http1_max_buf_size` bounds what
//! the connection holds, `tcp_notsent_lowat` what the system holds unsent.
#![cfg(any(target_os = "android", target_os = "linux"))]

use std::io::Read;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http_body::{Body as HttpBody, Frame, SizeHint};

const PIECE: usize = 8 * 1024;

/// A body of `left` bytes that counts what is taken from it.
struct Counted {
    left: usize,
    taken: Arc<AtomicU64>,
}

impl HttpBody for Counted {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, std::io::Error>>> {
        if self.left == 0 {
            return Poll::Ready(None);
        }
        let piece = PIECE.min(self.left);
        self.left -= piece;
        self.taken.fetch_add(piece as u64, Ordering::SeqCst);
        Poll::Ready(Some(Ok(Frame::data(Bytes::from(vec![7; piece])))))
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.left as u64)
    }
}

/// How many bytes of an 8 MiB body `client` takes while its peer, having read
/// the request's head, reads nothing more.
async fn taken_by_a_peer_that_stops(client: reqwest::Client) -> u64 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let (done, hold) = std::sync::mpsc::channel::<()>();
    let peer = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = stream.read(&mut [0; 512]);
        let _ = hold.recv();
    });
    let taken = Arc::new(AtomicU64::new(0));
    let body = reqwest::Body::wrap(Counted { left: 8 * 1024 * 1024, taken: taken.clone() });
    let sent = tokio::time::timeout(Duration::from_millis(500), client.put(&url).body(body).send()).await;
    assert!(sent.is_err(), "the peer answers nothing");
    drop(done);
    peer.join().unwrap();
    taken.load(Ordering::SeqCst)
}

#[tokio::test]
async fn small_send_buffers_keep_a_body_near_its_peer() {
    let plain = reqwest::Client::builder().no_proxy().build().unwrap();
    let small = reqwest::Client::builder()
        .no_proxy()
        .http1_max_buf_size(16 * 1024)
        .tcp_notsent_lowat(16 * 1024)
        .build()
        .unwrap();
    let plain = taken_by_a_peer_that_stops(plain).await;
    let small = taken_by_a_peer_that_stops(small).await;
    eprintln!("taken ahead of a stopped peer: {plain} bytes by default, {small} with small send buffers");
    assert!(small < plain / 2, "{small} bytes taken with small send buffers, {plain} without");
}
