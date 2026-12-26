//! Exercises the actual signal owner in a child of this test process only.
use super::ShutdownSignals;
use std::{
    io::{self, BufRead, BufReader, Write},
    process::{Child, Command, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};
use tokio::{runtime::Builder, sync::oneshot};

const CHILD_MODE: &str = "PANGROVA_TEST_PROCESS_SIGNAL_CHILD";
const TEST_NAME: &str = "original_os_signals_drain_once";
const OUTER_BOUND: Duration = Duration::from_secs(30);

struct ChildUnderTest(Child);

impl Drop for ChildUnderTest {
    fn drop(&mut self) {
        // Reap only this test's child, also on an assertion or deadline failure.
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn announce(marker: &str) {
    println!("{marker}");
    io::stdout().flush().unwrap();
}

fn run_child() {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let mut signals = ShutdownSignals::install().unwrap();
        announce("SIGNAL_ARMED");
        signals.wait(|| announce("METRICS_REQUEST")).await.unwrap();

        let (ack, acknowledged) = oneshot::channel();
        std::thread::spawn(move || {
            let mut line = String::new();
            io::stdin().read_line(&mut line).unwrap();
            assert_eq!(line, "finish\n");
            let _ = ack.send(());
        });
        signals
            .drain(
                async {
                    announce("DRAIN_STARTED");
                    acknowledged.await.map_err(io::Error::other)?;
                    announce("DRAIN_JOINED");
                    Ok(())
                },
                tokio::time::Instant::now() + OUTER_BOUND,
            )
            .await
            .unwrap();
    });
}

fn expect_marker(lines: &mpsc::Receiver<String>, marker: &str, until: Instant) {
    loop {
        // An exact test invocation can prefix the first marker with a libtest label.
        let line = lines
            .recv_timeout(until.saturating_duration_since(Instant::now()))
            .unwrap();
        if line.ends_with(marker) {
            return;
        }
        assert!(
            !line.contains("DRAIN_"),
            "unexpected signal lifecycle marker: {line}"
        );
    }
}

fn signal_child(child: &Child, signal: &str) {
    let status = Command::new("kill")
        .arg(signal)
        .arg(child.id().to_string())
        .status()
        .unwrap();
    assert!(
        status.success(),
        "failed to signal the owned child: {status}"
    );
}

fn check_process(first: &str) {
    let (_, module) = module_path!().split_once("::").unwrap();
    let mut child = ChildUnderTest(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &format!("{module}::{TEST_NAME}"), "--nocapture"])
            .env(CHILD_MODE, "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = child.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            if tx.send(line.unwrap()).is_err() {
                break;
            }
        }
    });
    let until = Instant::now() + OUTER_BOUND;
    expect_marker(&rx, "SIGNAL_ARMED", until);
    signal_child(&child.0, "-USR1");
    expect_marker(&rx, "METRICS_REQUEST", until);
    signal_child(&child.0, first);
    expect_marker(&rx, "DRAIN_STARTED", until);
    signal_child(&child.0, "-INT");
    signal_child(&child.0, "-TERM");
    // Keep the original work unfinished across a bounded observation window.
    // Signal delivery may coalesce; it must never substitute for that work.
    let observe = Duration::from_millis(120).min(until.saturating_duration_since(Instant::now()));
    assert!(
        matches!(
            rx.recv_timeout(observe),
            Err(mpsc::RecvTimeoutError::Timeout)
        ),
        "a repeated signal completed or abandoned the original drain"
    );
    assert!(
        child.0.try_wait().unwrap().is_none(),
        "child exited before drain was released"
    );
    child
        .0
        .stdin
        .take()
        .unwrap()
        .write_all(b"finish\n")
        .unwrap();
    expect_marker(&rx, "DRAIN_JOINED", until);
    // The absolute bound applies to process termination as well as to its markers.
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(status.success(), "owned child returned {status}");
            break;
        }
        assert!(
            Instant::now() < until,
            "child announced completion but did not exit"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    reader.join().unwrap();
    assert!(rx.try_iter().all(|line| !line.contains("DRAIN_")));
}

#[test]
fn original_os_signals_drain_once() {
    if std::env::var_os(CHILD_MODE).is_some() {
        run_child();
        return;
    }
    for first in ["-INT", "-TERM"] {
        check_process(first);
    }
}

#[tokio::test]
async fn deadline_does_not_turn_unfinished_or_late_work_into_success() {
    let never_done = ShutdownSignals::install().unwrap();
    let end = tokio::time::Instant::now() + Duration::from_millis(20);
    let timeout = never_done
        .drain(std::future::pending(), end)
        .await
        .unwrap_err();
    assert_eq!(timeout.kind(), io::ErrorKind::TimedOut);
    assert_eq!(
        timeout.to_string(),
        "actual process drain not confirmed before absolute deadline"
    );
    let already_late = ShutdownSignals::install().unwrap();
    let end = tokio::time::Instant::now() - Duration::from_millis(1);
    let late = already_late.drain(async { Ok(()) }, end).await.unwrap_err();
    assert_eq!(late.kind(), io::ErrorKind::TimedOut);
    assert_eq!(
        late.to_string(),
        "actual process drain completed beyond absolute deadline"
    );
}

#[tokio::test]
async fn shutdown_error_is_returned_to_the_process_supervisor() {
    let signals = ShutdownSignals::install().unwrap();
    let error = signals
        .drain(
            async { Err(io::Error::from(io::ErrorKind::BrokenPipe)) },
            tokio::time::Instant::now() + OUTER_BOUND,
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
}
