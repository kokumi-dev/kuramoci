use std::error::Error;
use std::ffi::OsString;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use tokio::sync::Semaphore;

use crate::storage::Reserve;

/// The text `--help` prints.
pub const USAGE: &str = "\
Usage: kuramoci [OPTIONS]

Options:
      --data-dir <PATH>           Directory for content [default: /var/lib/kuramoci]
      --disk-reserve <BYTES|N%>   Free space below which pushes stop, 0 for none [default: 15%]
      --listen <IP:PORT>          Address to listen on [default: 127.0.0.1:5000]
      --header-timeout <SECONDS>  Time a client has to send request headers [default: 30]
      --body-timeout <SECONDS>    Time a body may pause, or go on after its answer [default: 30]
      --upload-timeout <SECONDS>  Time an upload may go unused before it is deleted [default: 86400]
      --grace-period <SECONDS>    Time a push, mount, HEAD or untag keeps content [default: 21600]
      --gc-interval <SECONDS>     Time between garbage collections [default: 3600]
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
    /// Pulls, deletes and garbage collection go on below it (ADR 2, point
    /// 6).
    pub disk_reserve: Reserve,
    pub listen: SocketAddr,
    /// Also limits how long a connection may stay idle between requests.
    pub header_timeout: Duration,
    /// Also limits how long a connection goes on reading a body that is
    /// still arriving after its answer.
    pub body_timeout: Duration,
    pub upload_timeout: Duration,
    /// How long garbage collection keeps content that a repository received,
    /// mounted or confirmed, or a manifest that lost a tag, even if nothing
    /// keeps it (ADR 2, point 1, and ADR 5, point 2). Also how long it removes
    /// nothing after a start (ADR 2, point 2).
    pub grace_period: Duration,
    pub gc_interval: Duration,
    pub max_connections: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from("/var/lib/kuramoci"),
            // kubelet's default hard eviction starts at 10 % free on a node's
            // filesystem and at 15 % on its image filesystem, either of which
            // the data directory may share.
            disk_reserve: Reserve::Percent(15),
            // Local only, until TLS and authentication exist.
            listen: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 5000),
            // hyper's default.
            header_timeout: Duration::from_secs(30),
            body_timeout: Duration::from_secs(30),
            // A day: long enough to resume after an outage, short enough that
            // abandoned uploads give their space back.
            upload_timeout: Duration::from_hours(24),
            // Has to outlast the slowest push of one image (ADR 2,
            // "Consequences").
            grace_period: Duration::from_hours(6),
            // Garbage goes at most an interval and the time of a run after its
            // grace period ends, and each run reads every blob and manifest
            // row: an hour adds a sixth to the default grace period, plus the
            // time of a run, with six runs in it.
            gc_interval: Duration::from_hours(1),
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
            Some("--disk-reserve") => {
                config.disk_reserve = value(
                    &mut args,
                    "--disk-reserve",
                    "bytes or a percentage below 100%",
                    |text: String| reserve(&text),
                )?;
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
            Some("--upload-timeout") => {
                // A week at most, so that abandoned uploads give their space
                // back.
                config.upload_timeout =
                    seconds(&mut args, "--upload-timeout", 604_800, "1 to 604800")?;
            }
            // A week at most, so that what no root reaches gives its space
            // back, also on a site that restarts now and then: nothing is
            // removed for a grace period after a start.
            Some("--grace-period") => {
                config.grace_period = seconds(&mut args, "--grace-period", 604_800, "1 to 604800")?;
            }
            // A day at most, so that garbage goes within a day of its grace
            // period.
            Some("--gc-interval") => {
                config.gc_interval = seconds(&mut args, "--gc-interval", 86_400, "1 to 86400")?;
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

/// A number of bytes, or a percentage of the filesystem's size such as `15%`.
/// A percentage of 100 or more would refuse every push.
fn reserve(text: &str) -> Option<Reserve> {
    match text.strip_suffix('%') {
        Some(percent) => percent
            .parse()
            .ok()
            .filter(|percent| *percent < 100)
            .map(Reserve::Percent),
        None => text.parse().ok().map(Reserve::Bytes),
    }
}

/// The upper bound keeps a deadline, now plus the timeout, from overflowing.
fn timeout(
    args: &mut impl Iterator<Item = OsString>,
    option: &'static str,
) -> Result<Duration, UsageError> {
    seconds(args, option, 3600, "1 to 3600")
}

/// From 1 to `max` seconds, which `expected` says in words.
fn seconds(
    args: &mut impl Iterator<Item = OsString>,
    option: &'static str,
    max: u64,
    expected: &'static str,
) -> Result<Duration, UsageError> {
    value(args, option, expected, |seconds: u64| {
        (1..=max)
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
            "--disk-reserve",
            "99%",
            "--listen",
            "[::1]:0",
            "--header-timeout",
            "3600",
            "--body-timeout",
            "1",
            "--upload-timeout",
            "604800",
            "--grace-period",
            "604800",
            "--gc-interval",
            "86400",
            "--max-connections",
            "1",
        ];
        let expected = Config {
            data_dir: PathBuf::from("data"),
            disk_reserve: Reserve::Percent(99),
            listen: SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0),
            header_timeout: Duration::from_secs(3600),
            body_timeout: Duration::from_secs(1),
            upload_timeout: Duration::from_hours(168),
            grace_period: Duration::from_hours(168),
            gc_interval: Duration::from_hours(24),
            max_connections: 1,
        };
        assert_eq!(parse_args(&args), Ok(Command::Run(expected)));
    }

    #[test]
    fn rejects_invalid_values() {
        for args in [
            ["--data-dir", ""],
            ["--disk-reserve", "100%"],
            ["--disk-reserve", "-1"],
            ["--disk-reserve", "-1%"],
            ["--disk-reserve", "1.5%"],
            ["--disk-reserve", "10G"],
            ["--disk-reserve", "%"],
            ["--listen", "localhost:5000"],
            ["--header-timeout", "0"],
            ["--header-timeout", "3601"],
            ["--body-timeout", "0"],
            ["--upload-timeout", "0"],
            ["--upload-timeout", "604801"],
            ["--grace-period", "0"],
            ["--grace-period", "604801"],
            ["--gc-interval", "0"],
            ["--gc-interval", "86401"],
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

    #[test]
    fn reserves_15_percent_by_default() {
        let Ok(Command::Run(config)) = parse_args(&[]) else {
            panic!("no options refused");
        };
        assert_eq!(config.disk_reserve, Reserve::Percent(15));
    }

    #[test]
    fn parses_a_disk_reserve_in_bytes_or_percent() {
        for (value, expected) in [
            ("0", Reserve::Bytes(0)),
            ("18446744073709551615", Reserve::Bytes(u64::MAX)),
            ("0%", Reserve::Percent(0)),
        ] {
            let Ok(Command::Run(config)) = parse_args(&["--disk-reserve", value]) else {
                panic!("{value} refused");
            };
            assert_eq!(config.disk_reserve, expected);
        }
    }
}
