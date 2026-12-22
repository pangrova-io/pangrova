#!/usr/bin/env bash
# ==============================================================================
# pangrova-cli.sh — Pangrova interactive and batch SQL CLI client
#
# Usage:
#   bin/pangrova-cli.sh [--host <host>] [--port <port>] [--catalog <name>] [options...]
#   bin/pangrova-cli.sh --help
#
# Environment:
#   PANGROVA_HOME              — Project root (auto-detected from script location)
#   PANGROVA_CONF_DIR          — Config directory (default: $PANGROVA_HOME/etc)
#   PANGROVA_COORDINATOR_URL   — Coordinator URL, e.g. http://host:8080 (parsed into --host/--port
#                              if --host and --port are not explicitly provided)
#   JAVA_HOME                — JDK 17+ path
#
# All arguments are transparently passed through to PangrovaCli.
# Default connection values (host=localhost, port=8080) are handled internally.
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PANGROVA_HOME="${PANGROVA_HOME:-$(cd "$SCRIPT_DIR/.." && pwd)}"
PANGROVA_CONF_DIR="${PANGROVA_CONF_DIR:-$PANGROVA_HOME/etc}"

# --- Help ---
usage() {
    cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Pangrova interactive and batch SQL CLI client.

Connection Options:
  --host <host>              Coordinator host (default: localhost)
  --port <port>              Coordinator port (default: 8080)
  --catalog <name>           Default catalog to use for queries
  --schema <name>            Default schema within the catalog
  --query-timeout <duration> Query timeout, e.g. 30s, 5m or bare seconds
  --token-env <name>       Read Bearer token from an existing environment variable
  --file <path>             Execute one UTF-8 SQL statement; failures exit nonzero
  --output <path>           New batch result output file (default: stdout)
  --execution-receipt <path> New JSON receipt after FINISHED and result consumption

Durable SQL Session Options:
  --sql-session-action <open|head|receipt|close>
                           Execute one standalone lifecycle operation (JSON stdout)
  --sql-session-id <uuid>  Exact session identity for head, receipt, close or selected SQL
  --sql-session-lifetime-ms <milliseconds>
                           Open-only lifetime (1000 through 86400000)
  --query-id <id>          Exact query ID (SET receipt or diagnostics action)
  --timezone <zone>        Optional timezone default for open
  --locale <tag>           Optional locale default for open
  --idempotency-key <key>  Retained key for open or selected SQL batch
  --sql-session-revision <revision>
                           Exact revision for selected SQL; requires --file, session ID and key

Detached Query Job Options:
  --query-job-action <submit|submit-history-merge|status|cancel|await|consume>
                           One owner-bound job operation (JSON stdout)
  --query-job-receipt <path>
                           Private durable submission receipt (new on submit)
  --query-job-timeout <duration>
                           Status deadline (default: 30s); required for await/consume
  --query-job-target <terminal|drained>
                           Explicit await milestone, not result consumption
  --query-job-output <path>
                           Consume-only dedicated new Arrow IPC result file
                           Submit uses --file and optional exact session selection
  --result-tls-root-ca <PEM>
                           Trust roots for Flight consumption
  --result-tls-certificate-chain <PEM> --result-tls-private-key <PEM>
                           For mutual TLS supply both and explicit result trust roots
  submit-history-merge     Use --dataset-history-request <enrollment> and --idempotency-key <key>

Query Diagnostics Options:
  --query-diagnostics-action <history|profile>
                           Observe one exact query's diagnostics (JSON stdout)
  --query-id <id>          Exact query identity; no receipt recovery or SQL execution
  --query-profile-source <current|history>
                           Required for profile only; stdout omits the original SQL

Dataset Options:
  --dataset-action status  Observe one exact logical Dataset version (JSON stdout)
  --dataset-catalog <name> --dataset-schema <name> --dataset-name <name>
                           Exact Dataset identity (no default or latest selection)
  --dataset-version <n>    Positive signed 64-bit version
  --dataset-action export|page --dataset-output <new Arrow IPC file>
  --dataset-start <n> --dataset-stop <n> [--dataset-columns <JSON array>]
                           Required range for materialized reads
  --dataset-checkpoint-out <new file> [--dataset-checkpoint-in <file>]
                           Required candidate file for page and physical-page
  --dataset-page-rows <n>  Optional cap for page, mandatory for physical-page
  --dataset-action physical-members --dataset-member-limit <n> [--dataset-member-after <token>]
  --dataset-action physical-page --dataset-member <start> --dataset-columns <JSON array>
                           Supply new IPC output and checkpoint files as above

Retained History Options:
  --dataset-action history-source|history-progress --dataset-stream <name>
  --dataset-action history-range|history-head|history-materialize --dataset-stream <name>
  --dataset-action history-enroll|history-export
  --dataset-history-request <path>
                           Required except for history-source and history-progress
  history-head, history-materialize, history-enroll and history-export require exact Dataset identity.
  history-materialize and history-export require --dataset-output. Only history-export accepts --dataset-checkpoint.

Stage Import Options:
  --stage-import-action <submit|status|sources|cancel|await>
                           Execute one standalone authorized Stage job action (JSON stdout)
  --stage-import-request <path>
                           Submit-only canonical Stage intent JSON file (caller retains exact UUID)
  --stage-import-id <uuid>  Exact job ID for status, sources, cancel or await
  --stage-source-offset <n> Source ordinal offset (default: 0)
  --stage-source-limit <n>  One page (default: 64, maximum: 128)
  --stage-import-timeout <duration>
                           Await-only explicit deadline; no implicit cancellation

FILE Operation Options:
  --file-action <metadata|stat|list|download|upload|abort-upload|delete|presign|stage-url>
                           One authorized FILE operation (JSON stdout), no SQL execution
  --file-kind <stages|volumes>
  --file-catalog <name> --file-schema <name> --file-space <name>
                           Exact logical FILE space identity
  --file-path <relative>   Exact relative FILE object path
  --file-prefix <relative> Listing prefix (default: root)
  --file-page-size <n>     One bounded page, 1 through 1000 (default: 1000)
  --file-page-token <token> Exact continuation from the prior page
  --file-destination <path> Dedicated local download file (new by default)
  --file-checkpoint <path> Canonical durable download progress receipt
  --file-resume <true|false> Explicit download/multipart resume (default: false)
  --file-window-bytes <n> Confirmed download window, at most 64 MiB
  --file-source <path>    Existing stable local upload file
  --file-upload-mode <single|multipart>
                           Explicit upload protocol (single: binary, no resume)
  --file-content-type <mime>
                           Explicit multipart MIME; single is application/octet-stream
  --file-upload-receipt <path>
                           Required private multipart receipt; explicit abort also uses it
  --file-result-receipt <path>
                           Optional new durable actual FileVersion after upload completion
  --file-version-receipt <path>
                           Required observed FileVersion for exact delete (no fresh stat)
  --file-url-mode <read|write>
                           Explicit provider bearer URL mode
  --file-url-ttl <seconds> Requested provider URL lifetime (1–604800, default: 120)
  --file-worker-origins <uri[,uri...]>
                           Explicit reachable Worker HTTPS origins
  --file-worker-ca <path> Independent Worker PEM trust roots
  --file-allow-plain-http <true|false>
                           Explicit development-only plaintext Worker (default: false)
  --file-timeout <duration> Worker transfer deadline (default: 30s)
  --file-chunk-bytes <n>   Bounded FILE data chunk, at most 8 MiB (default: 1 MiB)

Standalone lifecycle and FILE actions cannot be combined with unrelated actions or batch-output options.
Detached query submit uses --file without executing the synchronous batch shell.
All options are passed through to PangrovaCli.

Environment Variables:
  PANGROVA_HOME              Project root directory (auto-detected)
  PANGROVA_CONF_DIR          Config directory (default: \$PANGROVA_HOME/etc)
  PANGROVA_COORDINATOR_URL   Coordinator URL (e.g. https://coordinator:8080); --host/--port
                           are extracted from it when not explicitly provided on the command line
  NO_COLOR                   Disable ANSI color in interactive output
  COLUMNS                    Optional terminal width override; below 80 uses the compact wordmark

Examples:
  $(basename "$0")
  $(basename "$0") --host coordinator.example.com --port 8080
  $(basename "$0") --host localhost --port 8080 --catalog my_iceberg
  $(basename "$0") --catalog my_iceberg --schema main --query-timeout 30m
  $(basename "$0") --file q01.sql --output results.txt --execution-receipt execution.json
  $(basename "$0") --sql-session-action open --sql-session-lifetime-ms 300000 --idempotency-key open-job
  $(basename "$0") --sql-session-action head --sql-session-id <session-uuid>
  PANGROVA_COORDINATOR_URL=http://coordinator:8080 $(basename "$0") --catalog my_iceberg
EOF
    exit 0
}

# Check for --help before Java setup (fast path)
for arg in "$@"; do
    if [[ "$arg" == "--help" ]]; then
        usage
    fi
done

# --- Source environment overrides ---
# shellcheck source=/dev/null
[[ -f "$PANGROVA_CONF_DIR/pangrova-env.sh" ]] && source "$PANGROVA_CONF_DIR/pangrova-env.sh"

# --- Resolve Java ---
if [[ -n "${JAVA_HOME:-}" ]]; then
    JAVA="$JAVA_HOME/bin/java"
else
    JAVA="$(command -v java 2>/dev/null || true)"
fi

if [[ -z "$JAVA" || ! -x "$JAVA" ]]; then
    echo "ERROR: Java not found. Set JAVA_HOME or add java to PATH." >&2
    exit 1
fi

JAVA_VERSION=$("$JAVA" -version 2>&1 | head -1 | sed -E 's/.*"([0-9]+).*/\1/')
if [[ "$JAVA_VERSION" -lt 17 ]]; then
    echo "ERROR: Java 17+ required, found Java $JAVA_VERSION" >&2
    exit 1
fi

# --- Resolve the isolated executable; never mix embedded dependencies into lib/*.jar. ---
CLI_DIRECTORY="$PANGROVA_HOME/cli"
if [[ ! -d "$CLI_DIRECTORY" ]]; then
    CLI_DIRECTORY="$PANGROVA_HOME/pangrova-client/pangrova-client-cli/target"
fi
CLI_JARS=()
for jar in "$CLI_DIRECTORY"/pangrova-client-cli-*-exec.jar; do
    [[ -f "$jar" ]] && CLI_JARS+=("$jar")
done
if [[ "${#CLI_JARS[@]}" -ne 1 ]]; then
    echo "ERROR: Expected one CLI executable in $CLI_DIRECTORY; found ${#CLI_JARS[@]}. Build the CLI package." >&2
    exit 1
fi

# --- JVM options (lightweight for CLI) ---
JAVA_OPTS="-Xms256m -Xmx512m --add-opens=java.base/java.nio=ALL-UNNAMED"

# --- PANGROVA_COORDINATOR_URL: extract host and port if not in args ---
URL_ARGS=()
if [[ -n "${PANGROVA_COORDINATOR_URL:-}" ]]; then
    HAS_HOST=false
    HAS_PORT=false
    for arg in "$@"; do
        [[ "$arg" == "--host" ]] && HAS_HOST=true
        [[ "$arg" == "--port" ]] && HAS_PORT=true
    done

    if [[ "$HAS_HOST" == "false" || "$HAS_PORT" == "false" ]]; then
        # Strip scheme: http:// or https://
        URL_WITHOUT_SCHEME="${PANGROVA_COORDINATOR_URL#*://}"
        # Strip any path suffix
        URL_HOST_PORT="${URL_WITHOUT_SCHEME%%/*}"
        URL_HOST="${URL_HOST_PORT%%:*}"
        URL_PORT="${URL_HOST_PORT##*:}"
        # If no port separator found, port equals host (i.e., no port in URL)
        [[ "$URL_PORT" == "$URL_HOST" ]] && URL_PORT=""

        [[ "$HAS_HOST" == "false" && -n "$URL_HOST" ]] && URL_ARGS+=("--host" "$URL_HOST")
        [[ "$HAS_PORT" == "false" && -n "$URL_PORT" ]] && URL_ARGS+=("--port" "$URL_PORT")
    fi
fi

# The launcher can inspect the real file descriptors regardless of JDK console implementation.
CLI_TERMINAL=false
CLI_WIDTH="${COLUMNS:-}"
if [[ -t 0 && -t 1 ]]; then
    CLI_TERMINAL=true
    if [[ ! "$CLI_WIDTH" =~ ^[1-9][0-9]*$ ]]; then
        # stty size is supported by both Linux and macOS; do not consume query input.
        TERMINAL_SIZE="$(stty size 2>/dev/null || true)"
        CLI_WIDTH="${TERMINAL_SIZE##* }"
    fi
fi
if [[ ! "$CLI_WIDTH" =~ ^[1-9][0-9]*$ ]]; then
    CLI_WIDTH=60
fi

# --- Start CLI (foreground, transparent passthrough) ---
exec "$JAVA" $JAVA_OPTS "-Dpangrova.cli.terminal=$CLI_TERMINAL" "-Dpangrova.cli.columns=$CLI_WIDTH" -jar "${CLI_JARS[0]}" "${URL_ARGS[@]+"${URL_ARGS[@]}"}" "$@"
