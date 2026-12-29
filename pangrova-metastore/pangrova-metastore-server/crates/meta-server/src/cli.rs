//! Typed command-line surface for the sole `meta-server` executable.
//! Every supported mode is parsed once into a typed `Command`; handlers never
//! index raw argv or repeat mode/arity checks.
use crate::config::input::invalid;
use meta_protocol::storage::PersistedLogId;
use std::{io, time::Duration};

pub const USAGE: &str = "usage: meta-server <serve|root-recover|fresh-root|resume-root|fresh-target|resume-target|prepare-genesis|probe-ready|probe-remote-ready|submit-root-emergency|resolve-root-emergency|submit-root-group|resolve-root-group|read-root-group> ...";
pub const PREPARE_GENESIS_USAGE: &str =
    "meta-server prepare-genesis <spec.json> <genesis-out> <manifest-body-out>";
pub const PROBE_READY_USAGE: &str = "meta-server probe-ready <https-endpoint> <tls-server-name> <server-leaf-sha256-hex> <ca.pem> <client.pem> <client.key> <cluster-hex> <group-hex> <scope-id-hex> <owner-epoch> <directory-rev> <authority-epoch> <timeout-ms>";
pub const PROBE_REMOTE_READY_USAGE: &str = "meta-server probe-remote-ready <config.json> <group-id-hex> <process-incarnation-hex> <timeout-ms>";
pub const ROOT_EMERGENCY_USAGE: &str = "meta-server <submit-root-emergency|resolve-root-emergency> <https-endpoint> <tls-server-name> <server-leaf-sha256-hex> <ca.pem> <new-admin.pem> <new-admin.key> <canonical-intent.bin> <raw-operator-public-key> <detached-signature> <timeout-ms>";
pub const ROOT_GROUP_USAGE: &str = "meta-server <submit-root-group|resolve-root-group|read-root-group> <https-endpoint> <tls-server-name> <server-leaf-sha256-hex> <ca.pem> <admin.pem> <admin.key> <original-intent.bin> <timeout-ms>";

pub const HELP: &str = "\
meta-server - Pangrova distributed metastore authority

USAGE:
  meta-server <MODE> [ARGS...]
  meta-server --version
  meta-server --help

SERVE MODES:
  serve <config.json> <group-hex> <process-incarnation-hex>
      Restart an already admitted, qualified voter.
  root-recover <config.json> <group-hex> <process-incarnation-hex>
      Execute explicit root recovery; never an automatic fallback.
  fresh-root <config.json> <group-hex> <process-incarnation-hex> <manifest> <genesis> <operator-key> <operator-sha256-hex>
      Bootstrap a root group from the original signed manifest and genesis.
  resume-root <config.json> <group-hex> <process-incarnation-hex> <manifest> <genesis> <operator-key> <operator-sha256-hex>
      Resume a pending root bootstrap from the original signed inputs.
  fresh-target <config.json> <group-hex> <process-incarnation-hex> <signed-manifest> <root-term> <root-node-id> <root-index>
      Bootstrap a pending non-root target group.
  resume-target <config.json> <group-hex> <process-incarnation-hex> <signed-manifest> <root-term> <root-node-id> <root-index>
      Resume a pending non-root target bootstrap.

OUTPUT MODES:
  prepare-genesis <spec.json> <genesis-out> <manifest-body-out>
      Write canonical unsigned root genesis and manifest-body files; print their digest hex.
  probe-ready <https-endpoint> <tls-server-name> <leaf-sha256-hex> <ca.pem> <client.pem> <client.key> <cluster-hex> <group-hex> <scope-id-hex> <owner-epoch> <directory-rev> <authority-epoch> <timeout-ms>
      Authenticated read-only root readiness probe; prints JSON.
  probe-remote-ready <config.json> <group-id-hex> <process-incarnation-hex> <timeout-ms>
      Authenticated remote-host placement readiness probe; prints JSON.

OPERATOR MODES:
  submit-root-emergency <https-endpoint> <tls-server-name> <leaf-sha256-hex> <ca.pem> <admin.pem> <admin.key> <canonical-intent.bin> <operator-pubkey> <challenge-signature-bin> <timeout-ms>
  resolve-root-emergency <https-endpoint> <tls-server-name> <leaf-sha256-hex> <ca.pem> <admin.pem> <admin.key> <canonical-intent.bin> <operator-pubkey> <challenge-signature-bin> <timeout-ms>
      Contact a running MetaServer to submit or resolve the operation; receipt output is canonical hex.
  submit-root-group <https-endpoint> <tls-server-name> <leaf-sha256-hex> <ca.pem> <admin.pem> <admin.key> <original-intent.bin> <timeout-ms>
  resolve-root-group <https-endpoint> <tls-server-name> <leaf-sha256-hex> <ca.pem> <admin.pem> <admin.key> <original-intent.bin> <timeout-ms>
  read-root-group <https-endpoint> <tls-server-name> <leaf-sha256-hex> <ca.pem> <admin.pem> <admin.key> <original-intent.bin> <timeout-ms>
      Root group provisioning/refresh/status helpers; receipts are hex, status is JSON.
";

const MAX_ARGUMENT_BYTES: usize = 4096;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransportArgs {
    pub endpoint: String,
    pub tls_server_name: String,
    pub server_leaf_sha256: String,
    pub ca: String,
    pub certificate: String,
    pub key: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BasicStartArgs {
    pub config: String,
    pub group_hex: String,
    pub process_hex: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootBootstrapArgs {
    pub config: String,
    pub group_hex: String,
    pub process_hex: String,
    pub manifest: String,
    pub genesis: String,
    pub operator_key: String,
    pub operator_key_sha256: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TargetBootstrapArgs {
    pub config: String,
    pub group_hex: String,
    pub process_hex: String,
    pub manifest: String,
    pub root_created: PersistedLogId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PrepareGenesisArgs {
    pub spec: String,
    pub genesis_out: String,
    pub manifest_out: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProbeReadyArgs {
    pub transport: TransportArgs,
    pub cluster_hex: String,
    pub group_hex: String,
    pub scope_id_hex: String,
    pub owner_epoch: u64,
    pub directory_revision: u64,
    pub authority_epoch: u64,
    pub timeout: Duration,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProbeRemoteReadyArgs {
    pub config: String,
    pub group_hex: String,
    pub process_hex: String,
    pub timeout: Duration,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EmergencyArgs {
    pub transport: TransportArgs,
    pub canonical_intent: String,
    pub operator_public_key: String,
    pub detached_signature: String,
    pub timeout: Duration,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootGroupOperation {
    Submit,
    Resolve,
    Read,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootGroupArgs {
    pub transport: TransportArgs,
    pub original_intent: String,
    pub timeout: Duration,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Command {
    Serve(BasicStartArgs),
    RootRecover(BasicStartArgs),
    FreshRoot(RootBootstrapArgs),
    ResumeRoot(RootBootstrapArgs),
    FreshTarget(TargetBootstrapArgs),
    ResumeTarget(TargetBootstrapArgs),
    PrepareGenesis(PrepareGenesisArgs),
    ProbeReady(ProbeReadyArgs),
    ProbeRemoteReady(ProbeRemoteReadyArgs),
    SubmitRootEmergency(EmergencyArgs),
    ResolveRootEmergency(EmergencyArgs),
    SubmitRootGroup(RootGroupArgs),
    ResolveRootGroup(RootGroupArgs),
    ReadRootGroup(RootGroupArgs),
    Version,
    Help,
}

impl Command {
    /// Canonical mode name used for lifecycle event fields.
    pub fn mode(&self) -> &'static str {
        match self {
            Self::Serve(_) => "serve",
            Self::RootRecover(_) => "root-recover",
            Self::FreshRoot(_) => "fresh-root",
            Self::ResumeRoot(_) => "resume-root",
            Self::FreshTarget(_) => "fresh-target",
            Self::ResumeTarget(_) => "resume-target",
            Self::PrepareGenesis(_) => "prepare-genesis",
            Self::ProbeReady(_) => "probe-ready",
            Self::ProbeRemoteReady(_) => "probe-remote-ready",
            Self::SubmitRootEmergency(_) => "submit-root-emergency",
            Self::ResolveRootEmergency(_) => "resolve-root-emergency",
            Self::SubmitRootGroup(_) => "submit-root-group",
            Self::ResolveRootGroup(_) => "resolve-root-group",
            Self::ReadRootGroup(_) => "read-root-group",
            Self::Version => "version",
            Self::Help => "help",
        }
    }
}

fn too_long(args: &[String]) -> bool {
    args.iter().any(|value| value.len() > MAX_ARGUMENT_BYTES)
}

fn transport(args: &[String]) -> TransportArgs {
    TransportArgs {
        endpoint: args[0].clone(),
        tls_server_name: args[1].clone(),
        server_leaf_sha256: args[2].clone(),
        ca: args[3].clone(),
        certificate: args[4].clone(),
        key: args[5].clone(),
    }
}

fn decimal_u64(text: &str, name: &'static str) -> io::Result<u64> {
    if text.is_empty() || text.len() > 20 || !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid(name));
    }
    text.parse::<u64>().map_err(|_| invalid(name))
}

pub fn parse_prepare_genesis(args: &[String]) -> io::Result<PrepareGenesisArgs> {
    if args.len() != 4
        || args.first().map(String::as_str) != Some("prepare-genesis")
        || too_long(args)
    {
        return Err(invalid(PREPARE_GENESIS_USAGE));
    }
    Ok(PrepareGenesisArgs {
        spec: args[1].clone(),
        genesis_out: args[2].clone(),
        manifest_out: args[3].clone(),
    })
}

pub fn parse_probe_ready(args: &[String]) -> io::Result<ProbeReadyArgs> {
    if args.len() != 14 || args.first().map(String::as_str) != Some("probe-ready") || too_long(args)
    {
        return Err(invalid(PROBE_READY_USAGE));
    }
    use crate::operator::limits::{parse_positive_u64, parse_probe_timeout};
    Ok(ProbeReadyArgs {
        transport: transport(&args[1..7]),
        cluster_hex: args[7].clone(),
        group_hex: args[8].clone(),
        scope_id_hex: args[9].clone(),
        owner_epoch: parse_positive_u64(&args[10], "positive owner_epoch required")?,
        directory_revision: parse_positive_u64(&args[11], "positive directory_rev required")?,
        authority_epoch: parse_positive_u64(&args[12], "positive authority_epoch required")?,
        timeout: parse_probe_timeout(&args[13])?,
    })
}

pub fn parse_probe_remote_ready(args: &[String]) -> io::Result<ProbeRemoteReadyArgs> {
    if args.len() != 5
        || args.first().map(String::as_str) != Some("probe-remote-ready")
        || too_long(args)
    {
        return Err(invalid(PROBE_REMOTE_READY_USAGE));
    }
    Ok(ProbeRemoteReadyArgs {
        config: args[1].clone(),
        group_hex: args[2].clone(),
        process_hex: args[3].clone(),
        timeout: crate::operator::limits::parse_probe_timeout(&args[4])?,
    })
}

pub fn parse_emergency(args: &[String]) -> io::Result<(bool, EmergencyArgs)> {
    if args.len() != 11 || too_long(args) {
        return Err(invalid(ROOT_EMERGENCY_USAGE));
    }
    let submit = match args[0].as_str() {
        "submit-root-emergency" => true,
        "resolve-root-emergency" => false,
        _ => return Err(invalid(ROOT_EMERGENCY_USAGE)),
    };
    Ok((
        submit,
        EmergencyArgs {
            transport: transport(&args[1..7]),
            canonical_intent: args[7].clone(),
            operator_public_key: args[8].clone(),
            detached_signature: args[9].clone(),
            timeout: crate::operator::limits::parse_operator_timeout(&args[10])?,
        },
    ))
}

pub fn parse_root_group(args: &[String]) -> io::Result<(RootGroupOperation, RootGroupArgs)> {
    if args.len() != 9 || too_long(args) {
        return Err(invalid(ROOT_GROUP_USAGE));
    }
    let operation = match args[0].as_str() {
        "submit-root-group" => RootGroupOperation::Submit,
        "resolve-root-group" => RootGroupOperation::Resolve,
        "read-root-group" => RootGroupOperation::Read,
        _ => return Err(invalid(ROOT_GROUP_USAGE)),
    };
    Ok((
        operation,
        RootGroupArgs {
            transport: transport(&args[1..7]),
            original_intent: args[7].clone(),
            timeout: crate::operator::limits::parse_operator_timeout(&args[8])?,
        },
    ))
}

fn parse_target(args: &[String]) -> io::Result<TargetBootstrapArgs> {
    let term = decimal_u64(&args[5], "invalid target root creation term")?;
    let node_id = decimal_u64(&args[6], "invalid target root creation node id")?;
    let index = decimal_u64(&args[7], "invalid target root creation index")?;
    if index == 0 {
        return Err(invalid("invalid target root creation log index"));
    }
    Ok(TargetBootstrapArgs {
        config: args[1].clone(),
        group_hex: args[2].clone(),
        process_hex: args[3].clone(),
        manifest: args[4].clone(),
        root_created: PersistedLogId {
            term,
            node_id,
            index,
        },
    })
}

/// Parse one complete `meta-server` argument vector (without argv[0]).
pub fn parse(args: &[String]) -> io::Result<Command> {
    let Some(first) = args.first() else {
        return Err(invalid(USAGE));
    };
    if args.len() == 1 && first == "--version" {
        return Ok(Command::Version);
    }
    if args.len() == 1 && (first == "--help" || first == "-h") {
        return Ok(Command::Help);
    }
    match first.as_str() {
        "prepare-genesis" => parse_prepare_genesis(args).map(Command::PrepareGenesis),
        "probe-ready" => parse_probe_ready(args).map(Command::ProbeReady),
        "probe-remote-ready" => parse_probe_remote_ready(args).map(Command::ProbeRemoteReady),
        "submit-root-emergency" => {
            parse_emergency(args).map(|(_, value)| Command::SubmitRootEmergency(value))
        }
        "resolve-root-emergency" => {
            parse_emergency(args).map(|(_, value)| Command::ResolveRootEmergency(value))
        }
        "submit-root-group" => {
            parse_root_group(args).map(|(_, value)| Command::SubmitRootGroup(value))
        }
        "resolve-root-group" => {
            parse_root_group(args).map(|(_, value)| Command::ResolveRootGroup(value))
        }
        "read-root-group" => parse_root_group(args).map(|(_, value)| Command::ReadRootGroup(value)),
        "serve" | "root-recover" => {
            if args.len() != 4 || too_long(args) {
                return Err(invalid(USAGE));
            }
            let value = BasicStartArgs {
                config: args[1].clone(),
                group_hex: args[2].clone(),
                process_hex: args[3].clone(),
            };
            Ok(if first == "serve" {
                Command::Serve(value)
            } else {
                Command::RootRecover(value)
            })
        }
        "fresh-root" | "resume-root" => {
            if args.len() != 8 || too_long(args) {
                return Err(invalid(USAGE));
            }
            let value = RootBootstrapArgs {
                config: args[1].clone(),
                group_hex: args[2].clone(),
                process_hex: args[3].clone(),
                manifest: args[4].clone(),
                genesis: args[5].clone(),
                operator_key: args[6].clone(),
                operator_key_sha256: args[7].clone(),
            };
            Ok(if first == "fresh-root" {
                Command::FreshRoot(value)
            } else {
                Command::ResumeRoot(value)
            })
        }
        "fresh-target" | "resume-target" => {
            if args.len() != 8 || too_long(args) {
                return Err(invalid(USAGE));
            }
            let value = parse_target(args)?;
            Ok(if first == "fresh-target" {
                Command::FreshTarget(value)
            } else {
                Command::ResumeTarget(value)
            })
        }
        _ => Err(invalid(USAGE)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| (*v).to_owned()).collect()
    }

    #[test]
    fn every_supported_mode_parses_to_its_typed_command() {
        let serve = strings(&["serve", "cfg.json", "67", "70"]);
        assert!(matches!(parse(&serve).unwrap(), Command::Serve(_)));
        let recover = strings(&["root-recover", "cfg.json", "67", "70"]);
        assert!(matches!(parse(&recover).unwrap(), Command::RootRecover(_)));
        let root = strings(&[
            "fresh-root",
            "cfg.json",
            "67",
            "70",
            "manifest",
            "genesis",
            "key",
            "sha",
        ]);
        assert!(matches!(parse(&root).unwrap(), Command::FreshRoot(_)));
        let mut resume_root = root.clone();
        resume_root[0] = "resume-root".into();
        assert!(matches!(
            parse(&resume_root).unwrap(),
            Command::ResumeRoot(_)
        ));
        let target = strings(&[
            "fresh-target",
            "cfg.json",
            "67",
            "70",
            "manifest",
            "1",
            "0",
            "2",
        ]);
        assert!(matches!(parse(&target).unwrap(), Command::FreshTarget(_)));
        let mut resume_target = target.clone();
        resume_target[0] = "resume-target".into();
        assert!(matches!(
            parse(&resume_target).unwrap(),
            Command::ResumeTarget(_)
        ));
        let genesis = strings(&["prepare-genesis", "spec.json", "genesis", "manifest"]);
        assert!(matches!(
            parse(&genesis).unwrap(),
            Command::PrepareGenesis(_)
        ));
        let probe = strings(&[
            "probe-ready",
            "https://127.0.0.1:9000",
            "localhost",
            "aa",
            "ca.pem",
            "client.pem",
            "client.key",
            "636c",
            "67",
            "726f6f74",
            "1",
            "2",
            "3",
            "1000",
        ]);
        assert!(matches!(parse(&probe).unwrap(), Command::ProbeReady(_)));
        let remote = strings(&["probe-remote-ready", "cfg.json", "67", "70", "3000"]);
        assert!(matches!(
            parse(&remote).unwrap(),
            Command::ProbeRemoteReady(_)
        ));
        let emergency = strings(&[
            "submit-root-emergency",
            "https://127.0.0.1:9000",
            "localhost",
            "aa",
            "ca.pem",
            "admin.pem",
            "admin.key",
            "intent.bin",
            "key.raw",
            "sig.bin",
            "5000",
        ]);
        assert!(matches!(
            parse(&emergency).unwrap(),
            Command::SubmitRootEmergency(_)
        ));
        let mut resolve_emergency = emergency.clone();
        resolve_emergency[0] = "resolve-root-emergency".into();
        assert!(matches!(
            parse(&resolve_emergency).unwrap(),
            Command::ResolveRootEmergency(_)
        ));
        let group = strings(&[
            "submit-root-group",
            "https://127.0.0.1:9000",
            "localhost",
            "aa",
            "ca.pem",
            "admin.pem",
            "admin.key",
            "intent.bin",
            "5000",
        ]);
        assert!(matches!(
            parse(&group).unwrap(),
            Command::SubmitRootGroup(_)
        ));
        let mut resolve_group = group.clone();
        resolve_group[0] = "resolve-root-group".into();
        assert!(matches!(
            parse(&resolve_group).unwrap(),
            Command::ResolveRootGroup(_)
        ));
        let mut read_group = group;
        read_group[0] = "read-root-group".into();
        assert!(matches!(
            parse(&read_group).unwrap(),
            Command::ReadRootGroup(_)
        ));
        assert_eq!(parse(&strings(&["--version"])).unwrap(), Command::Version);
        assert_eq!(parse(&strings(&["--help"])).unwrap(), Command::Help);
        assert_eq!(parse(&strings(&["-h"])).unwrap(), Command::Help);
    }

    #[test]
    fn help_lists_all_fourteen_modes_and_version() {
        for mode in [
            "serve",
            "root-recover",
            "fresh-root",
            "resume-root",
            "fresh-target",
            "resume-target",
            "prepare-genesis",
            "probe-ready",
            "probe-remote-ready",
            "submit-root-emergency",
            "resolve-root-emergency",
            "submit-root-group",
            "resolve-root-group",
            "read-root-group",
        ] {
            assert!(HELP.contains(mode), "missing mode in help: {mode}");
        }
        assert!(HELP.contains("--version"));
        assert!(HELP.contains("--help"));
    }

    #[test]
    fn invalid_arguments_and_modes_fail_closed_with_typed_usage() {
        assert_eq!(
            parse(&strings(&[])).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            parse(&strings(&["unknown"])).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            parse(&strings(&["serve"])).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        // Bootstrap mode requires the complete eight-argument shape.
        assert_eq!(
            parse(&strings(&["fresh-root", "cfg", "67", "70"]))
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        // Target root creation index must be a nonzero decimal.
        for index in ["0", "x", "18446744073709551616"] {
            let bad = strings(&[
                "fresh-target",
                "cfg",
                "67",
                "70",
                "manifest",
                "1",
                "0",
                index,
            ]);
            let error = parse(&bad).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert!(error.to_string().contains("invalid"));
        }
        // Oversized arguments are rejected for every mode family.
        let long = "a".repeat(MAX_ARGUMENT_BYTES + 1);
        let bad = strings(&["serve", "cfg", "67", &long]);
        assert_eq!(parse(&bad).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        // Operator family wrappers keep their exact usage errors.
        let bad = strings(&["probe-remote-ready", "cfg", "67", "70"]);
        assert_eq!(
            parse_probe_remote_ready(&bad).unwrap_err().to_string(),
            PROBE_REMOTE_READY_USAGE
        );
        let bad = strings(&["prepare-genesis", "spec"]);
        assert_eq!(
            parse_prepare_genesis(&bad).unwrap_err().to_string(),
            PREPARE_GENESIS_USAGE
        );
        let bad = strings(&["resolve-root-group", "endpoint"]);
        assert_eq!(
            parse_root_group(&bad).unwrap_err().to_string(),
            ROOT_GROUP_USAGE
        );
        let bad = strings(&["resolve-root-emergency", "endpoint"]);
        assert_eq!(
            parse_emergency(&bad).unwrap_err().to_string(),
            ROOT_EMERGENCY_USAGE
        );
        let bad = strings(&["probe-ready", "endpoint"]);
        assert_eq!(
            parse_probe_ready(&bad).unwrap_err().to_string(),
            PROBE_READY_USAGE
        );
    }
}
