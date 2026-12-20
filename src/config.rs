use std::error::Error;
use std::ffi::OsString;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use tokio::sync::Semaphore;

/// The text `--help` prints.
pub const USAGE: &str = "\
Usage: kuramoci [OPTIONS]

Options:
      --data-dir <PATH>           Directory for content [default: /var/lib/kuramoci]
      --listen <IP:PORT>          Address to listen on [default: 127.0.0.1:5000]
      --header-timeout <SECONDS>  Time a client has to send request headers [default: 30]
      --body-timeout <SECONDS>    Time a request body may pause [default: 30]
      --max-connections <NUMBER>  Connections served at once, others wait [default: 256]
  -h, --help                      Print this help
";

/// What the command line asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Run(Config),
    Help,
}

/// The settings of a running registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub data_dir: PathBuf,
    pub listen: SocketAddr,
    /// Also limits how long a connection may stay idle between requests.
    pub header_timeout: Duration,
    pub body_timeout: Duration,
    pub max_connections: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from("/var/lib/kuramoci"),
            // Local only, until TLS and authentication exist.
            listen: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 5000),
            // hyper's default.
            header_timeout: Duration::from_secs(30),
            body_timeout: Duration::from_secs(30),
            // Leaves file descriptors for storage below the common limit of 1024.
            max_connections: 256,
        }
    }
}

/// Parses the command-line arguments that follow the program name.
pub fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Command, UsageError> {
    let mut config = Config::default();
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("-h" | "--help") => return Ok(Command::Help),
            // A path need not be UTF-8.
            Some("--data-dir") => {
                let path = args.next().ok_or(UsageError::MissingValue("--data-dir"))?;
                if path.is_empty() {
                    return Err(UsageError::InvalidValue {
                        option: "--data-dir",
                        value: String::new(),
                        expected: "a path",
                    });
                }
                config.data_dir = path.into();
            }
            Some("--listen") => {
                config.listen = value(&mut args, "--listen", "an IP address and port", Some)?;
            }
            Some("--header-timeout") => {
                config.header_timeout = timeout(&mut args, "--header-timeout")?;
            }
            Some("--body-timeout") => {
                config.body_timeout = timeout(&mut args, "--body-timeout")?;
            }
            // tokio's semaphore panics above `MAX_PERMITS`.
            Some("--max-connections") => {
                config.max_connections = value(
                    &mut args,
                    "--max-connections",
                    "at least 1",
                    |number: usize| {
                        (1..=Semaphore::MAX_PERMITS)
                            .contains(&number)
                            .then_some(number)
                    },
                )?;
            }
            _ => return Err(UsageError::Unexpected(arg.to_string_lossy().into_owned())),
        }
    }
    Ok(Command::Run(config))
}

/// The upper bound keeps a deadline, now plus the timeout, from overflowing.
fn timeout(
    args: &mut impl Iterator<Item = OsString>,
    option: &'static str,
) -> Result<Duration, UsageError> {
    value(args, option, "1 to 3600", |seconds: u64| {
        (1..=3600)
            .contains(&seconds)
            .then_some(Duration::from_secs(seconds))
    })
}

/// Takes the value of `option` from `args` and parses it. `check` returns
/// `None` for a value out of range.
fn value<T: FromStr, U>(
    args: &mut impl Iterator<Item = OsString>,
    option: &'static str,
    expected: &'static str,
    check: impl FnOnce(T) -> Option<U>,
) -> Result<U, UsageError> {
    let value = args.next().ok_or(UsageError::MissingValue(option))?;
    let checked = value
        .to_str()
        .and_then(|text| text.parse().ok())
        .and_then(check);
    checked.ok_or_else(|| UsageError::InvalidValue {
        option,
        value: value.to_string_lossy().into_owned(),
        expected,
    })
}

/// A command line that `kuramoci` does not accept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UsageError {
    Unexpected(String),
    MissingValue(&'static str),
    InvalidValue {
        option: &'static str,
        value: String,
        expected: &'static str,
    },
}

impl fmt::Display for UsageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unexpected(arg) => write!(f, "unexpected argument `{arg}`"),
            Self::MissingValue(option) => write!(f, "`{option}` needs a value"),
            Self::InvalidValue {
                option,
                value,
                expected,
            } => write!(
                f,
                "invalid value `{value}` for `{option}`, expected {expected}"
            ),
        }
    }
}

impl Error for UsageError {}

#[cfg(test)]
mod tests {
    use std::net::Ipv6Addr;

    use super::*;

    fn parse_args(args: &[&str]) -> Result<Command, UsageError> {
        parse(args.iter().map(OsString::from))
    }

    #[test]
    fn parses_options() {
        let args = [
            "--data-dir",
            "data",
            "--listen",
            "[::1]:0",
            "--header-timeout",
            "3600",
            "--body-timeout",
            "1",
            "--max-connections",
            "1",
        ];
        let expected = Config {
            data_dir: PathBuf::from("data"),
            listen: SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0),
            header_timeout: Duration::from_secs(3600),
            body_timeout: Duration::from_secs(1),
            max_connections: 1,
        };
        assert_eq!(parse_args(&args), Ok(Command::Run(expected)));
    }

    #[test]
    fn rejects_invalid_values() {
        for args in [
            ["--data-dir", ""],
            ["--listen", "localhost:5000"],
            ["--header-timeout", "0"],
            ["--header-timeout", "3601"],
            ["--body-timeout", "0"],
            ["--max-connections", "0"],
        ] {
            let result = parse_args(&args);
            assert!(
                matches!(result, Err(UsageError::InvalidValue { .. })),
                "{args:?}"
            );
        }
        assert_eq!(
            parse_args(&["--listen"]),
            Err(UsageError::MissingValue("--listen"))
        );
    }
}
