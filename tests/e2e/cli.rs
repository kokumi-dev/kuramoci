use std::process::{Command, Output};

use crate::support::Kuramoci;

fn kuramoci(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_kuramoci"))
        .args(args)
        .output()
        .expect("run kuramoci")
}

#[test]
fn help_lists_the_options() {
    let output = kuramoci(&["--help"]);
    assert!(output.status.success(), "{}", output.status);
    let stdout = String::from_utf8_lossy(&output.stdout);
    for option in [
        "--data-dir",
        "--disk-reserve",
        "--listen",
        "--header-timeout",
        "--body-timeout",
        "--upload-timeout",
        "--grace-period",
        "--gc-interval",
        "--max-connections",
    ] {
        assert!(stdout.contains(option), "{option} missing in {stdout}");
    }
}

#[test]
fn usage_errors_exit_with_status_2() {
    let output = kuramoci(&["--unknown"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("`--unknown`"));
}

#[test]
fn an_address_in_use_exits_with_status_1() {
    let running = Kuramoci::start(&[]);
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let data_dir = data_dir.path().to_str().expect("UTF-8 path");
    let addr = running.addr().to_string();
    let output = kuramoci(&["--data-dir", data_dir, "--listen", &addr]);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("cannot listen on"));
}
