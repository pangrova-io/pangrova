#!/usr/bin/env python3
"""Zero-PostgreSQL MetaServer bare-metal deployment validation helpers."""
from __future__ import annotations

import json
from pathlib import Path
import posixpath
import re
import sys
import urllib.parse

RELEASE_DIR = Path(__file__).resolve().parents[2] / "release"
if str(RELEASE_DIR) not in sys.path:
    sys.path.insert(0, str(RELEASE_DIR))
import meta_release  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_SCHEMA = REPO_ROOT / "pangrova-metastore/pangrova-metastore-server/config/operator-config.schema.json"
CANONICAL_BINARY = "/usr/local/bin/meta-server"
INPUT_ROOT = "/etc/pangrova-meta"
STATE_ROOT = "/var/lib/pangrova-meta"
ROOT_SCOPE_HEX = "73797374656d2f726f6f742d6469726563746f72792f7631"
ROOT_MODES = ("serve", "fresh-root", "resume-root", "root-recover")
REMOTE_MODES = ("serve", "fresh-target", "resume-target")
ALL_MODES = tuple(sorted(set(ROOT_MODES) | set(REMOTE_MODES)))
INSTANCE_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,30}[a-z0-9])?$")
HEX_RE = re.compile(r"^(?:[0-9a-f]{2}){1,128}$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
POSITIVE_U64_RE = re.compile(r"^[1-9][0-9]{0,19}$")
U64_RE = re.compile(r"^(?:0|[1-9][0-9]{0,19})$")
DNS_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?$")
ENV_KEYS = {
    "META_MODE", "META_CONFIG", "META_GROUP_HEX", "META_PROCESS_HEX", "META_EXTRA_ARGS",
    "META_PROBE_KIND", "META_PROBE_TIMEOUT_MS", "META_PROBE_ENDPOINT",
    "META_PROBE_TLS_SERVER_NAME", "META_PROBE_SERVER_LEAF_SHA256_HEX",
    "META_PROBE_CA_PEM", "META_PROBE_CLIENT_CERT", "META_PROBE_CLIENT_KEY",
    "META_PROBE_CLUSTER_HEX", "META_PROBE_GROUP_HEX", "META_PROBE_SCOPE_ID_HEX",
    "META_PROBE_OWNER_EPOCH", "META_PROBE_DIRECTORY_REVISION",
    "META_PROBE_AUTHORITY_EPOCH",
}
FORBIDDEN_ENV_KEY_TOKENS = (
    "POSTGRES", "POSTGRESQL", "ZOOKEEPER", "ETCD", "JDBC", "RECOVERY_DAEMON",
    "RECOVERY-DAEMON", "LEGACY_PG", "FALLBACK",
)


def fail(message: str) -> None:
    raise ValueError(message)


def require(condition: bool, message: str) -> None:
    if not condition:
        fail(message)


def canonical_absolute(path: str, label: str) -> str:
    require(isinstance(path, str) and path.startswith("/"), f"{label}: absolute path required")
    require("\x00" not in path and not any(ord(ch) < 32 for ch in path), f"{label}: control character in path")
    require(path == posixpath.normpath(path), f"{label}: path is not canonical: {path}")
    require(not path.endswith("/") or path == "/", f"{label}: trailing slash in path: {path}")
    require(not any(ch.isspace() for ch in path), f"{label}: whitespace in path: {path}")
    return path


def ensure_under(path: str, root: str, label: str) -> str:
    canonical_absolute(path, label)
    require(path.startswith(root + "/"), f"{label}: {path} must be inside {root}/")
    return path


def check_pem(path: Path, private: bool, label: str) -> None:
    require(path.is_file() and not path.is_symlink(), f"{label}: missing regular file {path}")
    mode = path.stat().st_mode
    require(mode & 0o022 == 0, f"{label}: file is group/world writable: {path}")
    if private:
        require(mode & 0o077 == 0, f"{label}: private key permissions must be owner-only: {path}")
    data = path.read_bytes()
    require(0 < len(data) <= 1024 * 1024, f"{label}: invalid PEM size: {path}")
    if private:
        require(b"PRIVATE KEY-----" in data, f"{label}: private key PEM block missing: {path}")
    else:
        require(b"-----BEGIN CERTIFICATE-----" in data, f"{label}: certificate PEM block missing: {path}")


def check_canonical_directory(path: Path, label: str) -> None:
    require(path.is_dir() and not path.is_symlink(), f"{label}: missing directory {path}")
    require(path.resolve() == path, f"{label}: directory path is not canonical: {path}")


def config_paths(config: dict) -> list[tuple[str, bool]]:
    """Return (path, private_key) pairs referenced by the operator config."""
    authority = config["authority"]
    result = []
    for field, private in [("ca_pem", False), ("certificate_pem", False), ("private_key_pem", True)]:
        result.append((config["tls"][field], private))
    if authority["kind"] == "root":
        user = authority["user_listener"]
        for field, private in [("ca_pem", False), ("certificate_pem", False), ("private_key_pem", True)]:
            result.append((user["tls"][field], private))
        provider = authority["backup_provider"]
        for field, private in [("ca_pem", False), ("admin_certificate_pem", False), ("admin_private_key_pem", True)]:
            result.append((provider[field], private))
    return result


def validate_config(
    config: dict,
    schema_path: Path = DEFAULT_SCHEMA,
    expect_authority: str | None = None,
    check_files: bool = False,
    storage_root: str | None = None,
    input_root: str | None = None,
    host_root: Path | None = None,
) -> dict:
    meta_release.validate_operator_config(schema_path, config)
    authority = config["authority"]
    kind = authority["kind"]
    if expect_authority:
        require(kind == expect_authority, f"authority kind {kind!r} differs from expected {expect_authority!r}")
    storage = canonical_absolute(config["storage_root"], "storage_root")
    require(storage != "/", "storage_root must not be /")
    if storage_root:
        require(storage == storage_root, f"storage_root must equal {storage_root} on the provisioned host")
    peer_port = int(config["peer_bind"].rsplit(":", 1)[1])
    require(peer_port != 0, "peer_bind port must be nonzero")
    group_ids = [group["group_id_hex"] for group in config["groups"]]
    require(len(set(group_ids)) == len(group_ids), "duplicate local group_id_hex")
    components = [group["directory_component"] for group in config["groups"]]
    require(len(set(components)) == len(components), "duplicate local storage directory component")
    if kind == "root":
        user = authority["user_listener"]
        user_port = int(user["bind"].rsplit(":", 1)[1])
        require(user_port != 0 and user_port != peer_port, "user listener must use a distinct nonzero port")
    else:
        seed_groups = {seed["group_id_hex"] for seed in authority["root_seeds"]}
        require(not (seed_groups & set(group_ids)), "remote host cannot seed its own local group")
    paths = config_paths(config)
    for path, _ in paths:
        canonical_absolute(path, "config path")
        if input_root:
            ensure_under(path, input_root, "config path")
    if check_files:
        base = (host_root if host_root is not None else Path("/")).resolve()
        staged_storage = base / storage.lstrip("/")
        check_canonical_directory(staged_storage, "storage_root")
        seen = set()
        for path, private in paths:
            require(path not in seen, f"duplicate TLS identity path: {path}")
            seen.add(path)
            check_pem(base / path.lstrip("/"), private, "TLS credential")
    return {"authority": kind, "groups": len(config["groups"]), "storage_root": storage}


def load_config_file(path: Path) -> dict:
    require(path.is_file() and not path.is_symlink(), f"config file must be a regular file: {path}")
    return json.loads(path.read_text())


def parse_env_file(path: Path) -> dict[str, str]:
    require(path.is_file() and not path.is_symlink(), f"missing environment file: {path}")
    values: dict[str, str] = {}
    for number, raw in enumerate(path.read_text().splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        require("=" in line, f"{path}:{number}: expected key=value")
        key, value = line.split("=", 1)
        require(re.fullmatch(r"[A-Z][A-Z0-9_]*", key) is not None, f"{path}:{number}: invalid key {key!r}")
        forbidden = any(token in key for token in FORBIDDEN_ENV_KEY_TOKENS)
        require(not forbidden, f"{path}:{number}: legacy service setting {key} is forbidden")
        require(key in ENV_KEYS, f"{path}:{number}: unknown MetaServer deployment setting {key}")
        require(key not in values, f"{path}:{number}: duplicate setting {key}")
        value = value.strip()
        if value.startswith('"') or value.endswith('"'):
            require(value.startswith('"') and value.endswith('"') and len(value) >= 2, f"{path}:{number}: unbalanced quotes")
            value = value[1:-1]
        require('"' not in value and "'" not in value and "$" not in value and "`" not in value and "\\" not in value,
                f"{path}:{number}: unsupported shell/environment syntax in {key}")
        require("\x00" not in value and not any(ord(ch) < 32 for ch in value),
                f"{path}:{number}: control character in {key}")
        values[key] = value
    return values


def validate_env_file(path: Path, *, expected_authority: str | None = None, probe_only: bool = False) -> dict:
    values = parse_env_file(path)
    if probe_only:
        for key in values:
            require(key.startswith("META_PROBE_"),
                    f"{path}: non-probe setting {key} is forbidden in probe-ready.env")
    else:
        for key in values:
            require(not key.startswith("META_PROBE_"),
                    f"{path}: readiness probe setting {key} belongs in probe-ready.env")
    mode = None
    config_path = None
    group_hex = values.get("META_GROUP_HEX")
    process_hex = values.get("META_PROCESS_HEX")
    tokens: list[str] = []
    if not probe_only:
        for key in ("META_MODE", "META_CONFIG", "META_GROUP_HEX", "META_PROCESS_HEX"):
            require(key in values and values[key], f"{path}: missing {key}")
        mode = values["META_MODE"]
        require(mode in ALL_MODES, f"{path}: unsupported META_MODE {mode!r}")
        config_path = canonical_absolute(values["META_CONFIG"], "META_CONFIG")
        require(HEX_RE.fullmatch(group_hex) is not None, f"{path}: invalid META_GROUP_HEX")
        require(HEX_RE.fullmatch(process_hex) is not None, f"{path}: invalid META_PROCESS_HEX")
        extra = values.get("META_EXTRA_ARGS", "")
        tokens = extra.split()
        require(extra == " ".join(tokens), f"{path}: META_EXTRA_ARGS must not contain redundant whitespace")
        for token in tokens:
            require(not any(ch in token for ch in "\"'$`\\;\n\r\t"), f"{path}: unsafe META_EXTRA_ARGS token")
    if mode in ("fresh-root", "resume-root"):
        require(len(tokens) == 4, f"{path}: {mode} requires four bootstrap arguments")
        for index in (0, 1, 2):
            canonical_absolute(tokens[index], f"META_EXTRA_ARGS[{index}]")
        require(SHA256_RE.fullmatch(tokens[3]) is not None, f"{path}: operator signer pin must be 64 lowercase hex")
        if expected_authority:
            require(expected_authority == "root", f"{path}: {mode} requires root authority")
    elif mode in ("fresh-target", "resume-target"):
        require(len(tokens) == 4, f"{path}: {mode} requires four target bootstrap arguments")
        canonical_absolute(tokens[0], "META_EXTRA_ARGS[0]")
        require(U64_RE.fullmatch(tokens[1]) is not None, f"{path}: invalid root-created term")
        require(U64_RE.fullmatch(tokens[2]) is not None, f"{path}: invalid root-created node")
        require(POSITIVE_U64_RE.fullmatch(tokens[3]) is not None, f"{path}: invalid root-created index")
        if expected_authority:
            require(expected_authority == "remote", f"{path}: {mode} requires remote authority")
    elif mode is not None:
        require(not tokens, f"{path}: {mode} must not mount bootstrap arguments")
        if mode == "root-recover" and expected_authority:
            require(expected_authority == "root", f"{path}: root-recover requires root authority")
    probe_kind = values.get("META_PROBE_KIND")
    if probe_only:
        require(probe_kind in ("root", "remote"), f"{path}: missing or invalid META_PROBE_KIND")
    if probe_kind is not None:
        require(probe_kind in ("root", "remote"), f"{path}: META_PROBE_KIND must be root or remote")
        timeout = values.get("META_PROBE_TIMEOUT_MS", "")
        require(re.fullmatch(r"[1-9][0-9]{0,4}", timeout) is not None and int(timeout) <= 10000,
                f"{path}: invalid META_PROBE_TIMEOUT_MS")
        if probe_kind == "remote":
            if mode is not None:
                require(mode in ("serve", "fresh-target", "resume-target"), f"{path}: remote probe requires remote mode")
            require(expected_authority in (None, "remote"), f"{path}: remote probe requires remote authority")
            for key in (
                "META_PROBE_ENDPOINT", "META_PROBE_TLS_SERVER_NAME", "META_PROBE_SERVER_LEAF_SHA256_HEX",
                "META_PROBE_CA_PEM", "META_PROBE_CLIENT_CERT", "META_PROBE_CLIENT_KEY",
                "META_PROBE_CLUSTER_HEX", "META_PROBE_GROUP_HEX", "META_PROBE_SCOPE_ID_HEX",
                "META_PROBE_OWNER_EPOCH", "META_PROBE_DIRECTORY_REVISION", "META_PROBE_AUTHORITY_EPOCH",
            ):
                require(key not in values, f"{path}: remote probe must not declare {key}")
        else:
            require(expected_authority in (None, "root"), f"{path}: root probe requires root authority")
            for key in (
                "META_PROBE_ENDPOINT", "META_PROBE_TLS_SERVER_NAME", "META_PROBE_SERVER_LEAF_SHA256_HEX",
                "META_PROBE_CA_PEM", "META_PROBE_CLIENT_CERT", "META_PROBE_CLIENT_KEY",
                "META_PROBE_CLUSTER_HEX", "META_PROBE_GROUP_HEX", "META_PROBE_SCOPE_ID_HEX",
                "META_PROBE_OWNER_EPOCH", "META_PROBE_DIRECTORY_REVISION", "META_PROBE_AUTHORITY_EPOCH",
            ):
                require(key in values and values[key], f"{path}: missing {key} for root readiness probe")
            require(values["META_PROBE_ENDPOINT"].startswith("https://"), f"{path}: probe endpoint must use HTTPS")
            endpoint = urllib.parse.urlsplit(values["META_PROBE_ENDPOINT"])
            try:
                endpoint_port = endpoint.port
            except ValueError:
                endpoint_port = None
            require(
                endpoint.scheme == "https" and bool(endpoint.hostname)
                and endpoint.username is None and endpoint.password is None
                and endpoint.path in ("", "/") and not endpoint.query and not endpoint.fragment
                and endpoint_port is not None and 1 <= endpoint_port <= 65535,
                f"{path}: probe endpoint must be an explicit HTTPS authority",
            )
            require(DNS_RE.fullmatch(values["META_PROBE_TLS_SERVER_NAME"]) is not None, f"{path}: invalid probe TLS server name")
            require(SHA256_RE.fullmatch(values["META_PROBE_SERVER_LEAF_SHA256_HEX"]) is not None, f"{path}: invalid probe server leaf SHA-256")
            for key in ("META_PROBE_CA_PEM", "META_PROBE_CLIENT_CERT", "META_PROBE_CLIENT_KEY"):
                canonical_absolute(values[key], key)
            for key in ("META_PROBE_CLUSTER_HEX", "META_PROBE_GROUP_HEX", "META_PROBE_SCOPE_ID_HEX"):
                require(HEX_RE.fullmatch(values[key]) is not None, f"{path}: invalid {key}")
            for key in ("META_PROBE_OWNER_EPOCH", "META_PROBE_DIRECTORY_REVISION", "META_PROBE_AUTHORITY_EPOCH"):
                require(POSITIVE_U64_RE.fullmatch(values[key]) is not None and int(values[key]) <= 2**64 - 1,
                        f"{path}: invalid {key}")
    return {"mode": mode, "config": config_path, "group_hex": group_hex,
            "process_hex": process_hex, "extra_args": tokens}


def validate_systemd_unit(text: str, path: str = "pangrova-meta@.service") -> None:
    required_lines = (
        "Type=exec",
        "User=pangrova-meta",
        "Group=pangrova-meta",
        "ExecStart=/usr/local/bin/meta-server $META_MODE $META_CONFIG $META_GROUP_HEX $META_PROCESS_HEX $META_EXTRA_ARGS",
        "EnvironmentFile=/etc/pangrova-meta/%i/meta-server.env",
        "KillSignal=SIGTERM",
        "KillMode=mixed",
        "Restart=on-failure",
        "NoNewPrivileges=true",
        "ProtectSystem=strict",
        "ReadWritePaths=/var/lib/pangrova-meta",
        "LimitNOFILE=65536",
        "MemoryAccounting=true",
        "CPUAccounting=true",
    )
    lines = text.splitlines()
    for line in required_lines:
        require(line in lines, f"{path}: missing systemd contract line: {line}")
    exec_lines = [line for line in lines if line.startswith("ExecStart=")]
    require(exec_lines == [
        "ExecStart=/usr/local/bin/meta-server $META_MODE $META_CONFIG $META_GROUP_HEX $META_PROCESS_HEX $META_EXTRA_ARGS"
    ], f"{path}: exactly one direct canonical ExecStart line is required")
    require(not any(line.startswith(("ExecStartPre=", "ExecStartPost=")) for line in lines),
            f"{path}: startup pre/post commands are not part of the deployment contract")
    require("TimeoutStopSec=" in text, f"{path}: missing graceful stop timeout")
    require("MemoryMax=" in text and "CPUQuota=" in text, f"{path}: missing resource limits")
    lowered = text.lower()
    for forbidden in ("postgres", "zookeeper", "etcd", "java", "recovery-daemon", "recovery_daemon"):
        require(forbidden not in lowered, f"{path}: legacy service reference is forbidden: {forbidden}")
    require("/usr/local/bin/meta-server\n" not in text and "ExecStart=/bin/sh" not in text,
            f"{path}: direct canonical binary execution required")


def validate_probe_env_shell(etc_root: Path, instance: str) -> None:
    """The shell probe script validates the same deployment files before executing."""
    env_dir = etc_root / instance
    require(env_dir.is_dir(), f"missing instance directory: {env_dir}")
    validate_env_file(env_dir / "meta-server.env")
    validate_env_file(env_dir / "probe-ready.env", probe_only=True)


def validate_deployment_layout(etc_root: Path, instance: str) -> dict:
    validate_probe_env_shell(etc_root, instance)
    return {"instance": instance, "binary": CANONICAL_BINARY}


def validate_dockerfile(path: Path) -> None:
    text = path.read_text()
    lines = text.splitlines()
    require(re.search(r"(?m)^FROM\s+\S+@sha256:[0-9a-f]{64}(?:\s+AS\s+[A-Za-z0-9_.-]+)?\s*$", text) is not None,
            "Meta container image must use an exact digest-pinned base image")
    require("COPY bin/meta-server /usr/local/bin/meta-server" in lines,
            "Meta container image must install the release binary at /usr/local/bin/meta-server")
    require(lines.count("ENTRYPOINT [\"/usr/local/bin/meta-server\"]") == 1,
            "Meta container image must execute /usr/local/bin/meta-server directly")
    require("STOPSIGNAL SIGTERM" in lines, "Meta container image must stop the server with SIGTERM")
    require("USER 10001:10001" in lines, "Meta container image must run as non-root 10001:10001")
    lowered = text.lower()
    for forbidden in ("postgres", "zookeeper", "etcd", "java", "recovery-daemon", "recovery_daemon"):
        require(forbidden not in lowered, f"Dockerfile references forbidden legacy service: {forbidden}")


def main(argv: list[str]) -> int:
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    config_cmd = sub.add_parser("config", help="Validate an operator configuration JSON document")
    config_cmd.add_argument("--config", type=Path, required=True)
    config_cmd.add_argument("--schema", type=Path, default=DEFAULT_SCHEMA)
    config_cmd.add_argument("--expect-authority", choices=("root", "remote"))
    config_cmd.add_argument("--check-files", action="store_true")
    config_cmd.add_argument("--storage-root")
    config_cmd.add_argument("--input-root")
    config_cmd.add_argument("--host-root", type=Path, default=Path("/"))

    env_cmd = sub.add_parser("env", help="Validate a systemd meta-server.env file")
    env_cmd.add_argument("--env", type=Path, required=True)
    env_cmd.add_argument("--expect-authority", choices=("root", "remote"))

    unit_cmd = sub.add_parser("unit", help="Validate the systemd unit contract")
    unit_cmd.add_argument("--unit", type=Path, required=True)

    docker_cmd = sub.add_parser("dockerfile", help="Validate the Meta container image path contract")
    docker_cmd.add_argument("--dockerfile", type=Path, required=True)

    args = parser.parse_args(argv)
    try:
        if args.command == "config":
            summary = validate_config(
                load_config_file(args.config), args.schema, args.expect_authority,
                args.check_files, args.storage_root, args.input_root, args.host_root,
            )
        elif args.command == "env":
            summary = validate_env_file(args.env, expected_authority=args.expect_authority)
        elif args.command == "unit":
            text = args.unit.read_text()
            validate_systemd_unit(text, str(args.unit))
            summary = {"unit": str(args.unit), "binary": CANONICAL_BINARY}
        else:
            validate_dockerfile(args.dockerfile)
            summary = {"dockerfile": str(args.dockerfile), "binary": CANONICAL_BINARY}
        print(json.dumps(summary, sort_keys=True))
    except (ValueError, OSError, json.JSONDecodeError) as error:
        print(f"deployment validation failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
