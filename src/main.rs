mod api;
mod config;
mod reference;
mod server;

use std::io::{self, Write};
use std::process::ExitCode;

use config::{Command, Config};
use server::{Server, Signals, Stopped};

fn main() -> ExitCode {
    let result = match config::parse(std::env::args_os().skip(1)) {
        Ok(Command::Run(config)) => run(&config),
        Ok(Command::Help) => io::stdout()
            .write_all(config::USAGE.as_bytes())
            .map(|()| ExitCode::SUCCESS),
        Err(err) => {
            report(&format!("{err}\nRun `kuramoci --help` for the options."));
            return ExitCode::from(2);
        }
    };
    result.unwrap_or_else(|err| {
        report(&err.to_string());
        ExitCode::FAILURE
    })
}

/// Runs the registry until it receives SIGINT or SIGTERM.
fn run(config: &Config) -> io::Result<ExitCode> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let server = Server::bind(config).await?;
        // Before the address is printed: whoever reads it may send a signal.
        let mut signals = Signals::install()?;
        // `writeln!` because `println!` panics if stdout is closed.
        writeln!(io::stdout(), "listening on {}", server.local_addr()?)?;
        Ok(match server.run(&mut signals).await {
            Stopped::Gracefully => ExitCode::SUCCESS,
            Stopped::Forced => {
                report("stopped without waiting for open connections");
                ExitCode::FAILURE
            }
        })
    })
}

/// Writes an error message to stderr.
fn report(message: &str) {
    // A failed write to stderr cannot be reported anywhere.
    let _ = writeln!(io::stderr(), "kuramoci: {message}");
}
