mod api;
mod config;
mod manifest;
mod reference;
mod server;
mod storage;

use std::error::Error;
use std::io::{self, Write};
use std::process::ExitCode;

use api::Api;
use config::{Command, Config};
use server::{Server, Signals, Stopped};
use storage::DataDir;

fn main() -> ExitCode {
    let result = match config::parse(std::env::args_os().skip(1)) {
        Ok(Command::Run(config)) => run(&config),
        Ok(Command::Help) => io::stdout()
            .write_all(config::USAGE.as_bytes())
            .map(|()| ExitCode::SUCCESS)
            .map_err(Box::from),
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
fn run(config: &Config) -> Result<ExitCode, Box<dyn Error>> {
    // Before listening: the clean-up must be done when a request arrives.
    let data_dir = DataDir::open(&config.data_dir, config.disk_reserve)?;
    if let Some(database) = data_dir.foreign_database() {
        report(&format!(
            "{} does not belong to its data directory, so no blob file is deleted, and files \
             and upload sessions stay as a crash left them; to clean up again, restore its own \
             database or start in an empty directory",
            database.display()
        ));
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let exit = runtime.block_on(async {
        let store = data_dir.store();
        tokio::spawn(store.clone().expire_uploads(config.upload_timeout));
        tokio::spawn(
            store
                .clone()
                .collect_garbage(config.grace_period, config.gc_interval),
        );
        let api = Api::new(store, config.body_timeout);
        let server = Server::bind(config, api).await?;
        // Before the address is printed: whoever reads it may send a signal.
        let mut signals = Signals::install()?;
        // `writeln!` because `println!` panics if stdout is closed.
        writeln!(io::stdout(), "listening on {}", server.local_addr()?)?;
        io::Result::Ok(match server.run(&mut signals).await {
            Stopped::Gracefully => ExitCode::SUCCESS,
            Stopped::Forced => {
                report("stopped without waiting for open connections");
                ExitCode::FAILURE
            }
        })
    })?;
    Ok(exit)
}

/// Writes an error message to stderr.
fn report(message: &str) {
    // A failed write to stderr cannot be reported anywhere.
    let _ = writeln!(io::stderr(), "kuramoci: {message}");
}
