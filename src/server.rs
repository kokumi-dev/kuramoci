//! The HTTP/1.1 server.
//!
//! Kuramoci uses hyper without a web framework. `axum::serve`, for example,
//! sets no timer on hyper's connections, so hyper applies no header timeout
//! and a client can hold a connection open without ever sending a request.

use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use hyper::Request;
use hyper::body::Incoming;
use hyper::header::{CONNECTION, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::GracefulShutdown;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Sleep;

use crate::api::{Api, RequestBody};
use crate::config::Config;

/// Pause after an `accept` error that is not about a single connection, such
/// as running out of file descriptors, so the loop does not spin.
const ACCEPT_ERROR_PAUSE: Duration = Duration::from_millis(100);

/// Room for large bearer tokens. hyper's default of about 400 KiB would let
/// 256 connections hold 100 MiB of headers.
const MAX_HEADER_SIZE: usize = 64 * 1024;

/// What a lingering connection reads at a time, into a buffer on the stack.
const DISCARD: usize = 8 * 1024;

/// A bound listener and the settings for the connections it accepts.
pub struct Server {
    listener: TcpListener,
    http: http1::Builder,
    connections: Arc<Semaphore>,
    body_timeout: Duration,
    api: Api,
}

/// How the server stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stopped {
    /// After the open connections had finished their requests and closed, a
    /// lingering one within `--body-timeout`.
    Gracefully,
    /// On a second signal, without waiting for the open connections.
    Forced,
}

impl Server {
    /// Binds the address in `config`.
    pub async fn bind(config: &Config, api: Api) -> io::Result<Self> {
        let listener = TcpListener::bind(config.listen).await.map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("cannot listen on {}: {err}", config.listen),
            )
        })?;
        let mut http = http1::Builder::new();
        // Without a timer, hyper applies no timeouts at all.
        http.timer(TokioTimer::new())
            .header_read_timeout(config.header_timeout)
            .max_header_size(MAX_HEADER_SIZE);
        Ok(Self {
            listener,
            http,
            connections: Arc::new(Semaphore::new(config.max_connections)),
            body_timeout: config.body_timeout,
            api,
        })
    }

    /// The address the server listens on, with the port the system chose if
    /// the configured port was 0.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Serves connections until the first signal. Then it stops accepting and
    /// waits until the open connections have finished their requests and
    /// closed, a lingering one within `--body-timeout`, or until a second
    /// signal.
    pub async fn run(self, signals: &mut Signals) -> Stopped {
        let graceful = GracefulShutdown::new();
        loop {
            // The permit comes before `accept`, so that connections over the
            // limit wait in the listen backlog.
            let next = async {
                let permit = Arc::clone(&self.connections).acquire_owned().await;
                (permit, self.listener.accept().await)
            };
            let (permit, accepted) = tokio::select! {
                next = next => next,
                () = signals.recv() => break,
            };
            // The semaphore is never closed.
            let Ok(permit) = permit else { break };
            match accepted {
                Ok((stream, _)) => self.serve(stream, permit, &graceful),
                Err(err) => accept_failed(&err).await,
            }
        }
        // Refuses new connections while the open ones finish.
        drop(self.listener);
        tokio::select! {
            () = graceful.shutdown() => Stopped::Gracefully,
            () = signals.recv() => Stopped::Forced,
        }
    }

    /// Serves one connection on a task of its own, which holds `permit` until
    /// the connection closes.
    fn serve(&self, stream: TcpStream, permit: OwnedSemaphorePermit, graceful: &GracefulShutdown) {
        // Nagle's algorithm holds back a small write until the data sent
        // before it is acknowledged, which a client on a kept-alive
        // connection may delay. Without it a connection still works, only
        // slower, so it is served even if setting it fails.
        let _ = stream.set_nodelay(true);
        let unread = Arc::new(AtomicBool::new(false));
        let socket = Socket {
            stream,
            unread: Arc::clone(&unread),
            linger: self.body_timeout,
            deadline: None,
        };
        let api = self.api.clone();
        let service = service_fn(move |request: Request<Incoming>| {
            let (api, unread) = (api.clone(), Arc::clone(&unread));
            async move {
                let request = request.map(|body| RequestBody::new(body, Arc::clone(&unread)));
                let mut response = api.handle(request).await;
                // The connection closes after an answer that left the body
                // unread (RFC 9112, section 9.3), and hyper says so itself
                // (RFC 9110, section 10.1.1) when it gives up on the body.
                // Where it reads the rest of a short body instead and would
                // keep the connection alive, the header closes it, so that it
                // does not linger when it closes later. The request's task,
                // which dropped the body, has finished.
                if unread.load(Ordering::Relaxed) {
                    let close = HeaderValue::from_static("close");
                    response.headers_mut().insert(CONNECTION, close);
                }
                Ok::<_, Infallible>(response)
            }
        });
        let connection = self.http.serve_connection(TokioIo::new(socket), service);
        let connection = graceful.watch(connection);
        tokio::spawn(async move {
            // Errors come from the client and end only this connection.
            let _ = connection.await;
            drop(permit);
        });
    }
}

/// The socket of a connection. After an answer that left the request body
/// unread, it closes in stages, as RFC 9112, section 9.6, describes: hyper
/// closes the connection, and with the rest of the body still arriving, the
/// kernel would answer it with a reset, which can destroy the answer before
/// the client has read it. Go's HTTP client then reports the failed write
/// instead of the answer. hyper has no option for this.
///
/// So once the write side is shut down, it reads and discards until the
/// client closes, the read fails or `linger` has passed, in total. Meanwhile
/// the connection holds its permit, and a graceful stop waits for it. After
/// a body that timed out, it closes at once: its client has stopped sending.
struct Socket {
    stream: TcpStream,
    unread: Arc<AtomicBool>,
    linger: Duration,
    /// Set once the write side is shut down and the socket lingers.
    deadline: Option<Pin<Box<Sleep>>>,
}

impl Socket {
    fn poll_discard(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut discarded = [0; DISCARD];
        loop {
            if let Some(deadline) = &mut self.deadline
                && deadline.as_mut().poll(cx).is_ready()
            {
                return Poll::Ready(Ok(()));
            }
            let mut buf = ReadBuf::new(&mut discarded);
            match ready!(Pin::new(&mut self.stream).poll_read(cx, &mut buf)) {
                Ok(()) if !buf.filled().is_empty() => {}
                _ => return Poll::Ready(Ok(())),
            }
        }
    }
}

impl AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.deadline.is_none() {
            ready!(Pin::new(&mut this.stream).poll_shutdown(cx))?;
            if !this.unread.load(Ordering::Relaxed) {
                return Poll::Ready(Ok(()));
            }
            this.deadline = Some(Box::pin(tokio::time::sleep(this.linger)));
        }
        this.poll_discard(cx)
    }
}

/// Handles an error from `accept`.
async fn accept_failed(err: &io::Error) {
    if matches!(
        err.kind(),
        io::ErrorKind::ConnectionAborted | io::ErrorKind::ConnectionReset
    ) {
        return;
    }
    crate::report(&format!("cannot accept a connection: {err}"));
    tokio::time::sleep(ACCEPT_ERROR_PAUSE).await;
}

/// SIGINT and SIGTERM, which stop the server.
pub struct Signals {
    interrupt: Signal,
    terminate: Signal,
}

impl Signals {
    /// Installs the handlers. Before that, either signal ends the process at
    /// once.
    pub fn install() -> io::Result<Self> {
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
        })
    }

    /// Waits for the next SIGINT or SIGTERM.
    async fn recv(&mut self) {
        tokio::select! {
            _ = self.interrupt.recv() => {}
            _ = self.terminate.recv() => {}
        }
    }
}
