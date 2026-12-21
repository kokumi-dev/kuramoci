use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, ready};

use http_body_util::BodyExt;
use hyper::body::{Bytes, Frame, Incoming, SizeHint};
use hyper::header::{CONTENT_LENGTH, HeaderValue};
use hyper::{Method, Response};

use super::{Body, full};

/// The size of each read. hyper stops asking for chunks while its write buffer
/// is full, so a response to a slow client holds part of its content, not all
/// of it.
const CHUNK: usize = 64 * 1024;

type Reading = Pin<Box<dyn Future<Output = io::Result<Bytes>> + Send>>;
type Read = Box<dyn FnMut(u64, usize) -> Reading + Send>;

/// `len` bytes from `offset`, which `read` returns a chunk at a time. Its
/// exact size hint makes hyper send `Content-Length`.
pub struct SizedBody {
    read: Read,
    offset: u64,
    len: u64,
    reading: Option<Reading>,
}

impl SizedBody {
    /// `read(offset, len)` returns `len` bytes from `offset`.
    pub fn new<F>(
        offset: u64,
        len: u64,
        mut read: impl FnMut(u64, usize) -> F + Send + 'static,
    ) -> Self
    where
        F: Future<Output = io::Result<Bytes>> + Send + 'static,
    {
        Self {
            read: Box::new(move |offset, len| Box::pin(read(offset, len))),
            offset,
            len,
            reading: None,
        }
    }

    /// The response to GET, or to HEAD without the body but with its length.
    /// hyper keeps `Content-Length` on a response to HEAD, whose body is empty.
    pub fn into_response(self, method: &Method) -> Response<Body> {
        if method != Method::HEAD {
            return Response::new(self.into());
        }
        let mut response = Response::new(full(Bytes::new()));
        response
            .headers_mut()
            .insert(CONTENT_LENGTH, HeaderValue::from(self.len));
        response
    }
}

impl From<SizedBody> for Body {
    fn from(body: SizedBody) -> Self {
        body.boxed_unsync()
    }
}

impl hyper::body::Body for SizedBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        let this = self.get_mut();
        if this.len == 0 {
            return Poll::Ready(None);
        }
        let chunk = usize::try_from(this.len).map_or(CHUNK, |len| len.min(CHUNK));
        let reading = this
            .reading
            .get_or_insert_with(|| (this.read)(this.offset, chunk));
        let read = ready!(reading.as_mut().poll(cx));
        this.reading = None;
        Poll::Ready(Some(match read {
            Ok(data) => {
                this.offset += data.len() as u64;
                this.len -= data.len() as u64;
                Ok(Frame::data(data))
            }
            // hyper answers it by closing the connection.
            Err(err) => {
                this.len = 0;
                Err(err)
            }
        }))
    }

    fn is_end_stream(&self) -> bool {
        self.len == 0
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.len)
    }
}

/// The body of a request, which sets `unread` if it is dropped before its end
/// while it is still arriving: the connection then still carries the rest of
/// it.
pub struct RequestBody {
    incoming: Incoming,
    /// hyper's `is_end_stream` stays `false` for a chunked body that has
    /// ended.
    ended: bool,
    stalled: bool,
    unread: Arc<AtomicBool>,
}

impl RequestBody {
    pub fn new(incoming: Incoming, unread: Arc<AtomicBool>) -> Self {
        Self {
            incoming,
            ended: false,
            stalled: false,
            unread,
        }
    }

    /// Marks a body that stopped arriving for longer than the timeout. Its
    /// client has stopped sending, so the connection closes without waiting
    /// for the rest.
    pub fn stall(&mut self) {
        self.stalled = true;
    }
}

impl hyper::body::Body for RequestBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        let frame = ready!(Pin::new(&mut self.incoming).poll_frame(cx));
        self.ended |= frame.is_none();
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.ended || self.incoming.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.incoming.size_hint()
    }
}

impl Drop for RequestBody {
    fn drop(&mut self) {
        if !self.stalled && !hyper::body::Body::is_end_stream(self) {
            self.unread.store(true, Ordering::Relaxed);
        }
    }
}
