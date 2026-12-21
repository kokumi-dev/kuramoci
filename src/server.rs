//! The HTTP/1.1 server.
//!
//! Kuramoci uses hyper without a web framework. `axum::serve`, for example,
//! sets no timer on hyper's connections, so hyper applies no header timeout
//! and a client can hold a connection open without ever sending a request.

use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::GracefulShutdown;
use tokio::net::{TcpListener, TcpStream};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::api::Api;
use crate::config::Config;

/// Pause after an `accept` error that is not about a single connection, such
/// as running out of file descriptors, so the loop does not spin.
const ACCEPT_ERROR_PAUSE: Duration = Duration::from_millis(100);

/// Room for large bearer tokens. hyper's default of about 400 KiB would let
/// 256 connections hold 100 MiB of headers.
const MAX_HEADER_SIZE: usize = 64 * 1024;

/// A bound listener and the settings for the connections it accepts.
pub struct Server {
    listener: TcpListener,
    http: http1::Builder,
    connections: Arc<Semaphore>,
    api: Api,
}

/// How the server stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stopped {
    /// After the open connections had finished their requests.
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
            api,
        })
    }

    /// The address the server listens on, with the port the system chose if
    /// the configured port was 0.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Serves connections until the first signal. Then it stops accepting and
    /// waits until the open connections have finished their requests, or
    /// until a second signal.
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
        let api = self.api.clone();
        let service = service_fn(move |request| {
            let api = api.clone();
            async move { Ok::<_, Infallible>(api.handle(request).await) }
        });
        let connection = self.http.serve_connection(TokioIo::new(stream), service);
        let connection = graceful.watch(connection);
        tokio::spawn(async move {
            // Errors come from the client and end only this connection.
            let _ = connection.await;
            drop(permit);
        });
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
