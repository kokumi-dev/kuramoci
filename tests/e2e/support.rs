use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use tempfile::TempDir;

/// How long a test waits for a response or an exit before it fails.
pub const TIMEOUT: Duration = Duration::from_secs(10);

pub const OK: &str = "HTTP/1.1 200 OK";

/// On a port of its own choosing, so that tests can run in parallel.
pub fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_kuramoci"));
    command.args(["--listen", "127.0.0.1:0"]);
    command
}

/// Killed on drop.
pub struct Kuramoci {
    child: Child,
    addr: SocketAddr,
    data_dir: Option<TempDir>,
}

impl Kuramoci {
    /// In a new data directory.
    pub fn start(args: &[&str]) -> Self {
        let data_dir = tempfile::tempdir().expect("create a data directory");
        let mut kuramoci = Self::start_in(data_dir.path(), args);
        kuramoci.data_dir = Some(data_dir);
        kuramoci
    }

    pub fn start_in(data_dir: &Path, args: &[&str]) -> Self {
        let mut command = command();
        command.arg("--data-dir").arg(data_dir).args(args);
        Self::spawn(command)
    }

    /// Waits until it listens.
    pub fn spawn(mut command: Command) -> Self {
        let mut child = command
            .stdout(Stdio::piped())
            .spawn()
            .expect("start kuramoci");
        let stdout = child.stdout.take().expect("stdout of kuramoci");
        let mut line = String::new();
        BufReader::new(stdout)
            .read_line(&mut line)
            .expect("read the address");
        let addr = line
            .trim_end()
            .strip_prefix("listening on ")
            .and_then(|addr| addr.parse().ok())
            .unwrap_or_else(|| panic!("unexpected first line {line:?}"));
        Self {
            child,
            addr,
            data_dir: None,
        }
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    /// Opens a TCP connection that waits up to `TIMEOUT` for reads.
    pub fn connect(&self) -> TcpStream {
        let stream = TcpStream::connect(self.addr).expect("connect to kuramoci");
        stream
            .set_read_timeout(Some(TIMEOUT))
            .expect("set the read timeout");
        stream
    }

    /// Waits until `kuramoci` has accepted the connections opened so far, so
    /// that a signal cannot drop them from the listen backlog. It accepts in
    /// order, so it has once it answers a new connection.
    pub fn wait_until_accepted(&self) {
        let mut stream = self.connect();
        assert_eq!(get_v2(&mut stream), OK);
    }

    /// Sends SIGTERM.
    pub fn terminate(&self) {
        let pid = self.child.id().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status();
        assert!(kill.expect("run kill").success(), "kill failed");
    }

    /// Waits until `kuramoci` refuses new connections, which shows that it has
    /// begun to shut down.
    pub fn wait_until_refusing(&self) {
        let deadline = Instant::now() + TIMEOUT;
        while TcpStream::connect(self.addr).is_ok() {
            assert!(Instant::now() < deadline, "kuramoci still accepts");
            thread::sleep(Duration::from_millis(10));
        }
    }

    /// Waits until `kuramoci` exits.
    pub fn wait(&mut self) -> ExitStatus {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().expect("wait for kuramoci") {
                return status;
            }
            assert!(Instant::now() < deadline, "kuramoci did not exit");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Kuramoci {
    fn drop(&mut self) {
        // Fails only if the process has exited already.
        let _ = self.child.kill();
        let _ = self.child.wait();
        // Only once the process has exited.
        drop(self.data_dir.take());
    }
}

/// A client that returns every response as it is: it neither turns 4xx and
/// 5xx into errors nor follows redirects.
pub fn agent() -> ureq::Agent {
    ureq::Agent::config_builder()
        .http_status_as_error(false)
        .max_redirects(0)
        .timeout_global(Some(TIMEOUT))
        .build()
        .into()
}

pub fn send_get_v2(stream: &mut TcpStream) {
    stream
        .write_all(b"GET /v2/ HTTP/1.1\r\nHost: kuramoci\r\n\r\n")
        .expect("send GET /v2/");
}

/// Reads the head of a response without a body and returns its status line.
pub fn read_status_line(stream: &mut TcpStream) -> io::Result<String> {
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte)?;
        head.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&head);
    Ok(head.lines().next().unwrap_or_default().to_owned())
}

/// Sends `GET /v2/` and returns the status line of the response.
pub fn get_v2(stream: &mut TcpStream) -> String {
    send_get_v2(stream);
    read_status_line(stream).expect("read the response to GET /v2/")
}

/// Reads until the server closes `stream` and returns what it sent.
pub fn read_until_closed(stream: &mut TcpStream) -> Vec<u8> {
    let mut received = Vec::new();
    stream
        .read_to_end(&mut received)
        .expect("connection closed by kuramoci");
    received
}

/// The body of an error response, "Error Codes".
pub fn error(code: &str, message: &str) -> String {
    format!(r#"{{"errors":[{{"code":"{code}","message":"{message}"}}]}}"#)
}
