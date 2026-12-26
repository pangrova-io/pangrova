#!/bin/sh
# Strict zero-PG MetaServer readiness wrapper for bare-metal/service managers.
# Reads /etc/pangrova-meta/<instance>/{meta-server.env,probe-ready.env} without
# shell evaluation or sourcing, validates every field, then executes the
# canonical production binary at /usr/local/bin/meta-server.
set -eu

instance=${1:-}
etc_root=${2:-/etc/pangrova-meta}
case "$instance" in
  '') echo "usage: probe-ready.sh <instance> [etc-root]" >&2; exit 2 ;;
  *[!a-z0-9-]*) echo "invalid instance name" >&2; exit 2 ;;
esac
env_dir="$etc_root/$instance"
[ -d "$env_dir" ] || { echo "missing instance directory: $env_dir" >&2; exit 2; }

META_MODE=
META_CONFIG=
META_GROUP_HEX=
META_PROCESS_HEX=
META_EXTRA_ARGS=
META_PROBE_KIND=
META_PROBE_TIMEOUT_MS=
META_PROBE_ENDPOINT=
META_PROBE_TLS_SERVER_NAME=
META_PROBE_SERVER_LEAF_SHA256_HEX=
META_PROBE_CA_PEM=
META_PROBE_CLIENT_CERT=
META_PROBE_CLIENT_KEY=
META_PROBE_CLUSTER_HEX=
META_PROBE_GROUP_HEX=
META_PROBE_SCOPE_ID_HEX=
META_PROBE_OWNER_EPOCH=
META_PROBE_DIRECTORY_REVISION=
META_PROBE_AUTHORITY_EPOCH=

all_seen=" "

load_env() {
  file=$1
  kind=$2
  [ -f "$file" ] && [ ! -L "$file" ] || { echo "missing regular env file: $file" >&2; exit 2; }
  seen=" "
  while IFS= read -r line || [ -n "$line" ]; do
    case "$line" in
      ''|'#'*) continue ;;
    esac
    case "$line" in
      *=*) key=${line%%=*}; value=${line#*=} ;;
      *) echo "invalid env line in $file" >&2; exit 2 ;;
    esac
    case "$key" in
      ''|*[!A-Z0-9_]*) echo "invalid env key in $file" >&2; exit 2 ;;
    esac
    case "$kind:$key" in
      server:META_MODE|server:META_CONFIG|server:META_GROUP_HEX|server:META_PROCESS_HEX|server:META_EXTRA_ARGS) ;;
      probe:META_PROBE_*) ;;
      *) echo "unexpected env setting $key for $kind file $file" >&2; exit 2 ;;
    esac
    case "$seen" in
      *" $key "*) echo "duplicate env key $key in $file" >&2; exit 2 ;;
    esac
    seen="$seen$key "
    case "$all_seen" in
      *" $key "*) echo "duplicate env key $key across deployment env files" >&2; exit 2 ;;
    esac
    all_seen="$all_seen$key "
    case "$value" in
      \"*\")
        value=${value#\"}; value=${value%\"}
        case "$value" in *\"*) echo "invalid quoting for $key" >&2; exit 2 ;; esac
        ;;
      *\"*|*\'*|*'$'*|*'\`'*|*\\*) echo "unsupported env syntax for $key" >&2; exit 2 ;;
    esac
    case "$value" in
      *[![:print:]]*) echo "control character in $key" >&2; exit 2 ;;
    esac
    case "$key" in
      META_MODE) META_MODE=$value ;;
      META_CONFIG) META_CONFIG=$value ;;
      META_GROUP_HEX) META_GROUP_HEX=$value ;;
      META_PROCESS_HEX) META_PROCESS_HEX=$value ;;
      META_EXTRA_ARGS) META_EXTRA_ARGS=$value ;;
      META_PROBE_KIND) META_PROBE_KIND=$value ;;
      META_PROBE_TIMEOUT_MS) META_PROBE_TIMEOUT_MS=$value ;;
      META_PROBE_ENDPOINT) META_PROBE_ENDPOINT=$value ;;
      META_PROBE_TLS_SERVER_NAME) META_PROBE_TLS_SERVER_NAME=$value ;;
      META_PROBE_SERVER_LEAF_SHA256_HEX) META_PROBE_SERVER_LEAF_SHA256_HEX=$value ;;
      META_PROBE_CA_PEM) META_PROBE_CA_PEM=$value ;;
      META_PROBE_CLIENT_CERT) META_PROBE_CLIENT_CERT=$value ;;
      META_PROBE_CLIENT_KEY) META_PROBE_CLIENT_KEY=$value ;;
      META_PROBE_CLUSTER_HEX) META_PROBE_CLUSTER_HEX=$value ;;
      META_PROBE_GROUP_HEX) META_PROBE_GROUP_HEX=$value ;;
      META_PROBE_SCOPE_ID_HEX) META_PROBE_SCOPE_ID_HEX=$value ;;
      META_PROBE_OWNER_EPOCH) META_PROBE_OWNER_EPOCH=$value ;;
      META_PROBE_DIRECTORY_REVISION) META_PROBE_DIRECTORY_REVISION=$value ;;
      META_PROBE_AUTHORITY_EPOCH) META_PROBE_AUTHORITY_EPOCH=$value ;;
      *) echo "unknown MetaServer deployment setting $key" >&2; exit 2 ;;
    esac
  done < "$file"
}

require_path() {
  case "$1" in
    /*) ;;
    *) echo "$2 must be an absolute path" >&2; exit 2 ;;
  esac
  case "$1" in
    *' '*|*[![:print:]]*) echo "$2 contains whitespace or control characters" >&2; exit 2 ;;
  esac
}

require_hex() {
  value=$1; label=$2
  case "$value" in ''|*[!0-9a-f]*) echo "$label must be lowercase hex" >&2; exit 2 ;; esac
  length=${#value}
  [ "$length" -ge 2 ] && [ "$length" -le 256 ] && [ $((length % 2)) -eq 0 ] || {
    echo "$label has invalid hex length" >&2; exit 2
  }
}

require_sha256() {
  value=$1; label=$2
  case "$value" in *[!0-9a-f]*) echo "$label must be lowercase hex" >&2; exit 2 ;; esac
  [ "${#value}" -eq 64 ] || { echo "$label must be 64 hex characters" >&2; exit 2; }
}

require_positive() {
  value=$1; label=$2; limit=$3
  case "$value" in ''|*[!0-9]*) echo "$label must be decimal" >&2; exit 2 ;; esac
  case "$value" in *[1-9]*) ;; *) echo "$label must be positive" >&2; exit 2 ;; esac
  [ "${#value}" -le 20 ] || { echo "$label too long" >&2; exit 2; }
  [ "$value" -ge 1 ] && [ "$value" -le "$limit" ] || { echo "$label out of range" >&2; exit 2; }
}

load_env "$env_dir/meta-server.env" server
load_env "$env_dir/probe-ready.env" probe

case "$META_MODE" in
  serve|fresh-root|resume-root|root-recover|fresh-target|resume-target) ;;
  *) echo "invalid META_MODE" >&2; exit 2 ;;
esac
case "$META_MODE:$META_PROBE_KIND" in
  fresh-root:root|resume-root:root|fresh-target:remote|resume-target:remote) ;;
  serve:*|root-recover:root) ;;
  *) echo "META_MODE and META_PROBE_KIND are inconsistent" >&2; exit 2 ;;
esac
require_path "$META_CONFIG" META_CONFIG
require_hex "$META_GROUP_HEX" META_GROUP_HEX
require_hex "$META_PROCESS_HEX" META_PROCESS_HEX
require_positive "$META_PROBE_TIMEOUT_MS" META_PROBE_TIMEOUT_MS 10000

case "$META_PROBE_KIND" in
  remote)
    for setting in \
      "META_PROBE_ENDPOINT=$META_PROBE_ENDPOINT" \
      "META_PROBE_TLS_SERVER_NAME=$META_PROBE_TLS_SERVER_NAME" \
      "META_PROBE_SERVER_LEAF_SHA256_HEX=$META_PROBE_SERVER_LEAF_SHA256_HEX" \
      "META_PROBE_CA_PEM=$META_PROBE_CA_PEM" \
      "META_PROBE_CLIENT_CERT=$META_PROBE_CLIENT_CERT" \
      "META_PROBE_CLIENT_KEY=$META_PROBE_CLIENT_KEY" \
      "META_PROBE_CLUSTER_HEX=$META_PROBE_CLUSTER_HEX" \
      "META_PROBE_GROUP_HEX=$META_PROBE_GROUP_HEX" \
      "META_PROBE_SCOPE_ID_HEX=$META_PROBE_SCOPE_ID_HEX" \
      "META_PROBE_OWNER_EPOCH=$META_PROBE_OWNER_EPOCH" \
      "META_PROBE_DIRECTORY_REVISION=$META_PROBE_DIRECTORY_REVISION" \
      "META_PROBE_AUTHORITY_EPOCH=$META_PROBE_AUTHORITY_EPOCH"; do
      case "$setting" in
        *=) ;;
        *) echo "remote probe must not declare ${setting%%=*}" >&2; exit 2 ;;
      esac
    done
    exec /usr/local/bin/meta-server probe-remote-ready \
      "$META_CONFIG" "$META_GROUP_HEX" "$META_PROCESS_HEX" "$META_PROBE_TIMEOUT_MS"
    ;;
  root)
    case "$META_PROBE_ENDPOINT" in https://*) ;; *) echo "probe endpoint must use https" >&2; exit 2 ;; esac
    case "$META_PROBE_ENDPOINT" in *[!A-Za-z0-9./:_-]*) echo "invalid probe endpoint" >&2; exit 2 ;; esac
    case "$META_PROBE_TLS_SERVER_NAME" in ''|*[!A-Za-z0-9.-]*) echo "invalid probe TLS server name" >&2; exit 2 ;; esac
    require_sha256 "$META_PROBE_SERVER_LEAF_SHA256_HEX" META_PROBE_SERVER_LEAF_SHA256_HEX
    require_path "$META_PROBE_CA_PEM" META_PROBE_CA_PEM
    require_path "$META_PROBE_CLIENT_CERT" META_PROBE_CLIENT_CERT
    require_path "$META_PROBE_CLIENT_KEY" META_PROBE_CLIENT_KEY
    require_hex "$META_PROBE_CLUSTER_HEX" META_PROBE_CLUSTER_HEX
    require_hex "$META_PROBE_GROUP_HEX" META_PROBE_GROUP_HEX
    require_hex "$META_PROBE_SCOPE_ID_HEX" META_PROBE_SCOPE_ID_HEX
    require_positive "$META_PROBE_OWNER_EPOCH" META_PROBE_OWNER_EPOCH 999999999999999999
    require_positive "$META_PROBE_DIRECTORY_REVISION" META_PROBE_DIRECTORY_REVISION 999999999999999999
    require_positive "$META_PROBE_AUTHORITY_EPOCH" META_PROBE_AUTHORITY_EPOCH 999999999999999999
    exec /usr/local/bin/meta-server probe-ready \
      "$META_PROBE_ENDPOINT" "$META_PROBE_TLS_SERVER_NAME" "$META_PROBE_SERVER_LEAF_SHA256_HEX" \
      "$META_PROBE_CA_PEM" "$META_PROBE_CLIENT_CERT" "$META_PROBE_CLIENT_KEY" \
      "$META_PROBE_CLUSTER_HEX" "$META_PROBE_GROUP_HEX" "$META_PROBE_SCOPE_ID_HEX" \
      "$META_PROBE_OWNER_EPOCH" "$META_PROBE_DIRECTORY_REVISION" "$META_PROBE_AUTHORITY_EPOCH" \
      "$META_PROBE_TIMEOUT_MS"
    ;;
  *) echo "META_PROBE_KIND must be root or remote" >&2; exit 2 ;;
esac
