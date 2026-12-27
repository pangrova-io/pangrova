//! Bounded startup rejection checks shared by actual CLI process suites.
use std::{
    process::{Command, Stdio},
    time::{Duration, Instant},
};

pub(super) fn run_expect_denied(label: &str, command: Command) -> String {
    let mut command = command;
    command.stdout(Stdio::null()).stderr(Stdio::piped());
    let mut child = command.spawn().expect("spawn denied probe process");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.try_wait().expect("poll denied process") {
            let output = child.wait_with_output().expect("collect denied process");
            let stderr = String::from_utf8(output.stderr).expect("UTF-8 startup errors");
            assert!(!status.success(), "{label} unexpectedly succeeded");
            let lower = stderr.to_ascii_lowercase();
            assert!(
                lower.contains("denied") || lower.contains("invalid") || lower.contains("error"),
                "{label} failed without an explicit error: {stderr}"
            );
            return stderr;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("{label} did not exit within the denial deadline");
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

pub(super) fn reject_mixed_mode(mode: &str, command: Command) {
    let error = run_expect_denied(mode, command);
    assert!(
        error.contains("startup_failed")
            && error.contains("invalid_input")
            && error.contains("start mode is incompatible with the configured host authority")
            && !error.contains("listener_ready")
            && !error.contains("bootstrap_ready"),
        "{mode}: {error}"
    );
}
