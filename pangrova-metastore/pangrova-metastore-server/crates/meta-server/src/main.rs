#![recursion_limit = "512"]
//! Sole actual Meta server process. Explicit signed fresh/resume or ordinary
//! Ready-existing root startup; no fallback creation or old service runtime.
mod shutdown;
use meta_raft::replica::{ReadDeadline, TrustedReadClock};
use meta_server::{
    authority::LocalRootAuthority,
    bootstrap::VerifiedBootstrapInput,
    cli::{self, Command},
    clock::SystemReadClock,
    config::OperatorConfig,
    runtime::{self, RootStart, TargetStart},
};
use std::{
    io::{self, Write},
    path::Path,
    sync::{atomic::AtomicBool, Arc},
    time::Duration,
};
use tokio::time::Instant;

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, cli::USAGE)
}
fn end(cap: Duration) -> io::Result<Instant> {
    Instant::now().checked_add(cap).ok_or_else(invalid)
}
fn deadline(clock: &dyn TrustedReadClock, cap: Duration) -> io::Result<ReadDeadline> {
    let t = clock.now()?;
    let absolute = meta_server::clock::add_duration(t, cap).ok_or_else(invalid)?;
    ReadDeadline::start_recovery(t, absolute, cap).map_err(|_| invalid())
}
fn install_crypto_provider() -> io::Result<()> {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .map_err(|_| io::Error::other("actual TLS crypto provider already installed"))
}
/// A listener or maintenance exit is terminal even if the task returned
/// successfully. Prefer an already reported failure over a concurrent signal.
async fn wait_for_stop(
    signals: &mut shutdown::ShutdownSignals,
    monitor: &runtime::HostMonitor,
    mode: &str,
    group: &str,
) -> io::Result<()> {
    tokio::select! {
        biased;
        reason = monitor.failure() => {
            meta_server::observability::emit("runtime_failed", mode, group, "error", Some(reason), None);
            Err(io::Error::other(reason))
        }
        result = signals.wait(|| monitor.report_metrics(mode, group)) => result,
    }
}

/// All serving modes drain the original owners once, on one absolute
/// deadline. A completed drain must never turn a failed host into a clean exit.
async fn drain_host<F>(
    signals: shutdown::ShutdownSignals,
    mode: &str,
    group: &str,
    shutdown: Duration,
    stopped: io::Result<()>,
    shutdown_at: impl FnOnce(Instant) -> F,
) -> io::Result<()>
where
    F: std::future::Future<Output = io::Result<()>>,
{
    let stop = end(shutdown)?;
    meta_server::observability::emit("shutdown_begin", mode, group, "draining", None, None);
    let outcome = signals.drain(shutdown_at(stop), stop).await.and(stopped);
    match &outcome {
        Ok(()) => {
            meta_server::observability::emit("shutdown_complete", mode, group, "ok", None, None)
        }
        Err(error) => meta_server::observability::emit(
            "shutdown_complete",
            mode,
            group,
            "error",
            Some(meta_server::observability::error_class(error)),
            None,
        ),
    }
    outcome
}

/// Fixed worker stack for the sole product runtime. The mounted mTLS peer,
/// user and provider services plus Raft replication produce deep poll frames
/// for multi-voter requests; the 2 MiB Tokio default aborts the process with
/// a stack overflow in unoptimized builds and leaves no margin for larger
/// production frames. Virtual reservation is per worker thread; pages are
/// committed only when used.
const WORKER_STACK_BYTES: usize = 8 * 1024 * 1024;
fn main() -> io::Result<std::process::ExitCode> {
    use meta_server::observability::{flush_diagnostics, start_diagnostics};
    use std::process::ExitCode;
    start_diagnostics()?;
    let status = match run_process(serve()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            meta_server::observability::process_failed(&error);
            ExitCode::FAILURE
        }
    };
    flush_diagnostics();
    Ok(status)
}

fn run_process(entry: impl std::future::Future<Output = io::Result<()>>) -> io::Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(WORKER_STACK_BYTES)
        .build()?;
    let result = runtime.block_on(entry);
    if result.is_err() {
        // The host already attempted its bounded drain. Runtime::drop would
        // wait forever on a stuck spawn_blocking operation. The process is
        // failing; no claim that the outstanding physical work completed.
        runtime.shutdown_background();
    }
    result
}
fn cli_arguments(args: impl Iterator<Item = std::ffi::OsString>) -> io::Result<Vec<String>> {
    args.map(|arg| arg.into_string().map_err(|_| invalid()))
        .collect()
}

fn write_hex(mut output: impl Write, bytes: &[u8]) -> io::Result<()> {
    let mut line = meta_common::hex::encode_lower(bytes);
    line.push('\n');
    output.write_all(line.as_bytes())?;
    output.flush()
}

async fn serve() -> io::Result<()> {
    let args = cli_arguments(std::env::args_os().skip(1))?;
    dispatch(cli::parse(&args)?).await
}

async fn dispatch(command: Command) -> io::Result<()> {
    match command {
        Command::Version => {
            writeln!(io::stdout(), "meta-server {}", env!("CARGO_PKG_VERSION"))
        }
        Command::Help => {
            let mut output = io::stdout();
            output.write_all(cli::HELP.as_bytes())?;
            output.flush()
        }
        Command::PrepareGenesis(args) => {
            let digest = meta_server::operator::genesis::execute(&args)?;
            write_hex(io::stdout(), &digest).map_err(|error| {
                io::Error::new(
                    error.kind(),
                    "genesis files created but digest output failed",
                )
            })
        }
        Command::ProbeReady(args) => {
            install_crypto_provider()?;
            let proof = meta_server::operator::readiness::execute(args).await?;
            writeln!(io::stdout(), "{}", proof.to_json())
        }
        Command::ProbeRemoteReady(args) => {
            install_crypto_provider()?;
            let proof = meta_server::operator::readiness::execute_remote(args).await?;
            writeln!(io::stdout(), "{}", proof.to_json())
        }
        Command::SubmitRootGroup(args) => root_group(cli::RootGroupOperation::Submit, args).await,
        Command::ResolveRootGroup(args) => root_group(cli::RootGroupOperation::Resolve, args).await,
        Command::ReadRootGroup(args) => root_group(cli::RootGroupOperation::Read, args).await,
        Command::SubmitRootEmergency(args) => root_emergency(true, args).await,
        Command::ResolveRootEmergency(args) => root_emergency(false, args).await,
        Command::Serve(args) => {
            serve_start(StartCommand {
                mode: "serve",
                config: args.config,
                group_hex: args.group_hex,
                process_hex: args.process_hex,
                bootstrap: None,
            })
            .await
        }
        Command::RootRecover(args) => {
            serve_start(StartCommand {
                mode: "root-recover",
                config: args.config,
                group_hex: args.group_hex,
                process_hex: args.process_hex,
                bootstrap: None,
            })
            .await
        }
        Command::FreshRoot(args) => {
            serve_start(StartCommand {
                mode: "fresh-root",
                config: args.config,
                group_hex: args.group_hex,
                process_hex: args.process_hex,
                bootstrap: Some(StartBootstrap::Root {
                    manifest: args.manifest,
                    genesis: args.genesis,
                    operator_key: args.operator_key,
                    operator_key_sha256: args.operator_key_sha256,
                }),
            })
            .await
        }
        Command::ResumeRoot(args) => {
            serve_start(StartCommand {
                mode: "resume-root",
                config: args.config,
                group_hex: args.group_hex,
                process_hex: args.process_hex,
                bootstrap: Some(StartBootstrap::Root {
                    manifest: args.manifest,
                    genesis: args.genesis,
                    operator_key: args.operator_key,
                    operator_key_sha256: args.operator_key_sha256,
                }),
            })
            .await
        }
        Command::FreshTarget(args) => {
            serve_start(StartCommand {
                mode: "fresh-target",
                config: args.config,
                group_hex: args.group_hex,
                process_hex: args.process_hex,
                bootstrap: Some(StartBootstrap::Target {
                    manifest: args.manifest,
                    root_created: args.root_created,
                }),
            })
            .await
        }
        Command::ResumeTarget(args) => {
            serve_start(StartCommand {
                mode: "resume-target",
                config: args.config,
                group_hex: args.group_hex,
                process_hex: args.process_hex,
                bootstrap: Some(StartBootstrap::Target {
                    manifest: args.manifest,
                    root_created: args.root_created,
                }),
            })
            .await
        }
    }
}

async fn root_group(
    operation: cli::RootGroupOperation,
    args: cli::RootGroupArgs,
) -> io::Result<()> {
    install_crypto_provider()?;
    use meta_server::operator::group::{execute, Output};
    match execute(operation, args).await? {
        Output::Receipt(bytes) => write_hex(io::stdout(), &bytes).map_err(|error| {
            io::Error::new(
                error.kind(),
                "receipt output failed, use resolve-root-group with the exact original intent",
            )
        }),
        Output::Observation(value) => writeln!(io::stdout(), "{value}"),
    }
}

async fn root_emergency(submit: bool, args: cli::EmergencyArgs) -> io::Result<()> {
    install_crypto_provider()?;
    let receipt = meta_server::operator::emergency::execute(submit, args).await?;
    write_hex(io::stdout(), &receipt).map_err(|error| {
        io::Error::new(
            error.kind(),
            "receipt output failed; use resolve-root-emergency with the exact original intent",
        )
    })
}

struct StartCommand {
    mode: &'static str,
    config: String,
    group_hex: String,
    process_hex: String,
    bootstrap: Option<StartBootstrap>,
}

enum StartBootstrap {
    Root {
        manifest: String,
        genesis: String,
        operator_key: String,
        operator_key_sha256: String,
    },
    Target {
        manifest: String,
        root_created: meta_protocol::storage::PersistedLogId,
    },
}

async fn serve_start(start: StartCommand) -> io::Result<()> {
    let StartCommand {
        mode,
        config,
        group_hex,
        process_hex,
        bootstrap,
    } = start;
    meta_server::observability::emit("startup_begin", mode, &group_hex, "starting", None, None);
    let event_mode = mode.to_owned();
    let event_group = group_hex.clone();
    let ready_flag = Arc::new(AtomicBool::new(false));
    let ready_probe = ready_flag.clone();
    let startup: io::Result<()> = async move {
        let mut signals = shutdown::ShutdownSignals::install()?;
        // Exactly the qualified one product provider; no alternative crypto
        // fallback. Also used by tonic standard handshake and signed bootstrap.
        install_crypto_provider()?;
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let clock: Arc<dyn TrustedReadClock> = Arc::new(SystemReadClock::default());
        let current = Arc::new(LocalRootAuthority::new(clock.clone()));
        let root_id = OperatorConfig::decode_identity_hex(&group_hex)?;
        let process = OperatorConfig::decode_identity_hex(&process_hex)?;
        let operator = OperatorConfig::load(Path::new(&config))?;
        runtime::require_local_group(&operator, &group_hex)?;
        let mut config = operator.validate()?;
        let startup = config.startup_timeout();
        let shutdown = config.shutdown_timeout();
        let recovery = config.recovery_timeout();
        let allowed = if config.is_remote_only() {
            matches!(mode, "serve" | "fresh-target" | "resume-target")
        } else {
            matches!(mode, "serve" | "root-recover" | "fresh-root" | "resume-root")
        };
        if !allowed {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "start mode is incompatible with the configured host authority",
            ));
        }
        if config.is_remote_only() {
            let result = if mode == "serve" {
                let host =
                    runtime::start_remote_host(config, &process, clock.clone(), provider).await?;
                ready_probe.store(true, std::sync::atomic::Ordering::Release);
                meta_server::observability::emit("listener_ready", mode, &group_hex, "ok", None, None);
                let stopped = wait_for_stop(&mut signals, host.monitor(), mode, &group_hex).await;
                drain_host(signals, mode, &group_hex, shutdown, stopped, |end| {
                    host.shutdown_at(end)
                })
                .await
            } else {
                let (manifest, root_created) = match bootstrap {
                    Some(StartBootstrap::Target {
                        manifest,
                        root_created,
                    }) => (manifest, root_created),
                    _ => return Err(invalid()),
                };
                let target = runtime::start_pending_target(
                    config,
                    &root_id,
                    &process,
                    Path::new(&manifest),
                    root_created,
                    if mode == "fresh-target" {
                        TargetStart::Fresh
                    } else {
                        TargetStart::ResumePending
                    },
                    clock.clone(),
                    provider,
                )
                .await?;
                meta_server::observability::emit(
                    "bootstrap_ready",
                    mode,
                    &group_hex,
                    "ok",
                    None,
                    None,
                );
                let activated = tokio::select! {
                    biased;
                    stopped = wait_for_stop(&mut signals, target.monitor(), mode, &group_hex) => stopped.map(|_| None),
                    result = target.await_activated(startup) => result.map(|placement| Some(placement.root_applied.index)),
                };
                let stopped = match activated {
                    Ok(Some(applied)) => {
                        ready_probe.store(true, std::sync::atomic::Ordering::Release);
                        meta_server::observability::emit(
                            "listener_ready",
                            mode,
                            &group_hex,
                            "ok",
                            None,
                            Some(applied),
                        );
                        wait_for_stop(&mut signals, target.monitor(), mode, &group_hex).await
                    }
                    Ok(None) => Ok(()),
                    Err(error) => Err(error),
                };
                drain_host(signals, mode, &group_hex, shutdown, stopped, |end| {
                    target.shutdown_at(end)
                })
                .await
            };
            return result;
        }
        let user = config.take_user_listener()?;
        let (host, genesis_index) = if matches!(mode, "fresh-root" | "resume-root") {
            let (manifest, genesis, operator_key, operator_key_sha256) = match bootstrap {
                Some(StartBootstrap::Root {
                    manifest,
                    genesis,
                    operator_key,
                    operator_key_sha256,
                }) => (manifest, genesis, operator_key, operator_key_sha256),
                _ => return Err(invalid()),
            };
            let pin: [u8; 32] = OperatorConfig::decode_identity_hex(&operator_key_sha256)?
                .try_into()
                .map_err(|_| invalid())?;
            let input = VerifiedBootstrapInput::load(
                Path::new(&manifest),
                Path::new(&genesis),
                Path::new(&operator_key),
                pin,
                provider.as_ref(),
                clock.now()?,
                meta_protocol::root::bootstrap::MAX_SIGNED_ROOT_BOOTSTRAP_BYTES,
            )?;
            if input.verified.manifest().descriptor.group_id != root_id {
                return Err(invalid());
            }
            let mut boot = runtime::start_root(
                config,
                if mode == "fresh-root" {
                    RootStart::Fresh
                } else {
                    RootStart::ResumePending
                },
                input.verified,
                input.command,
                &process,
                current,
                clock.clone(),
                provider.clone(),
            )
            .await?;
            let monitor = boot.monitor().clone();
            let initialized = tokio::select! {
                biased;
                stopped = wait_for_stop(&mut signals, &monitor, mode, &group_hex) => stopped.map(|_| None),
                result = async {
                    boot.await_initial_ready(startup).await?;
                    match boot.status().await? {
                        meta_raft::node::RootBootstrapStatus::Committed(id) => Ok(Some(id.index)),
                        meta_raft::node::RootBootstrapStatus::Pending => Err(io::Error::other("root genesis lost committed status")),
                    }
                } => result,
            };
            let index = match initialized {
                Ok(Some(index)) => Some(index),
                stopped => {
                    return drain_host(
                        signals,
                        mode,
                        &group_hex,
                        shutdown,
                        stopped.map(|_| ()),
                        |end| boot.shutdown_at(end),
                    )
                    .await
                }
            };
            (boot.into_committed().await?, index)
        } else {
            (
                runtime::start_existing_root(
                    config,
                    &root_id,
                    &process,
                    current,
                    provider.clone(),
                    clock.clone(),
                )
                .await?,
                None,
            )
        };
        let mut host = host
            .start_user_listener(&root_id, user, clock.clone(), provider)
            .await?;
        ready_probe.store(true, std::sync::atomic::Ordering::Release);
        meta_server::observability::emit(
            "listener_ready",
            mode,
            &group_hex,
            "ok",
            None,
            genesis_index,
        );
        let stopped = async {
            if mode == "root-recover" {
                let limit = deadline(clock.as_ref(), recovery)?;
                let monitor = host.monitor().clone();
                let out = tokio::select! {
                    biased;
                    stopped = wait_for_stop(&mut signals, &monitor, mode, &group_hex) => return stopped,
                    result = host.supervised_root_recovery(limit) => result?,
                };
                // Never interrupt a valid original ACK with a second outer timeout.
                // A late completion cannot establish readiness for ongoing maintenance.
                limit.check(clock.now()?, None).map_err(|reason| match reason {
                    meta_raft::replica::DeadlineFailure::Exceeded => {
                        io::Error::new(io::ErrorKind::TimedOut, "root recovery deadline exceeded")
                    }
                    _ => io::Error::other("root recovery clock regressed"),
                })?;
                // Preserve the Java operator notice without panicking on a closed pipe.
                meta_server::observability::release_committed(out.released_at.index);
                out.floor_hydration?;
            }
            host.start_floor_maintenance()?;
            wait_for_stop(&mut signals, host.monitor(), mode, &group_hex).await
        }
        .await;
        drain_host(signals, mode, &group_hex, shutdown, stopped, |end| {
            host.shutdown_at(end)
        })
        .await
    }
    .await;
    if let Err(error) = &startup {
        if !ready_flag.load(std::sync::atomic::Ordering::Acquire) {
            meta_server::observability::emit(
                "startup_failed",
                &event_mode,
                &event_group,
                "error",
                Some(meta_server::observability::error_class(error)),
                None,
            );
        }
    }
    startup
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_argument_encoding_and_failed_output_are_io_errors() {
        use std::os::unix::{ffi::OsStringExt, net::UnixStream};
        let arg = std::ffi::OsString::from_vec(vec![0xff]);
        assert_eq!(
            cli_arguments([arg].into_iter()).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );

        let mut output = Vec::new();
        write_hex(&mut output, &[0, 15, 255]).unwrap();
        assert_eq!(output, b"000fff\n");
        let (writer, reader) = UnixStream::pair().unwrap();
        drop(reader);
        assert!(write_hex(writer, &[1, 2]).is_err());
    }

    #[test]
    fn runtime_failure_does_not_wait_forever_on_blocking_io() {
        let (release, blocked) = std::sync::mpsc::channel();
        let (done, result) = std::sync::mpsc::channel();
        let runtime = std::thread::spawn(move || {
            let error = run_process(async move {
                let (entered, started) = tokio::sync::oneshot::channel();
                tokio::task::spawn_blocking(move || {
                    entered.send(()).unwrap();
                    let _ = blocked.recv();
                });
                started.await.unwrap();
                Err(io::Error::from(io::ErrorKind::TimedOut))
            })
            .unwrap_err();
            done.send(error.kind()).unwrap();
        });
        let outcome = result.recv_timeout(Duration::from_secs(5));
        // Always release the actual blocking task, even on test failure.
        release.send(()).unwrap();
        runtime.join().unwrap();
        assert_eq!(outcome.unwrap(), io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn failed_host_drains_once_and_does_not_exit_cleanly() {
        let signals = shutdown::ShutdownSignals::install().unwrap();
        let (joined, done) = tokio::sync::oneshot::channel();
        let error = drain_host(
            signals,
            "serve",
            "67",
            Duration::from_secs(1),
            Err(io::Error::other("peer_listener_exited")),
            |stop| async move {
                assert!(stop > Instant::now());
                joined.send(()).unwrap();
                Ok(())
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.to_string(), "peer_listener_exited");
        done.await.unwrap();
    }

    #[tokio::test]
    async fn original_drain_deadline_also_applies_after_listener_failure() {
        let signals = shutdown::ShutdownSignals::install().unwrap();
        let error = drain_host(
            signals,
            "serve",
            "67",
            Duration::from_millis(20),
            Err(io::Error::other("user_listener_exited")),
            |_| std::future::pending(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }
}
