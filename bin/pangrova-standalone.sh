#!/usr/bin/env bash
# ==============================================================================
# pangrova-standalone.sh — Start Pangrova in Standalone mode (Coordinator + Worker)
#
# Usage:
#   bin/pangrova-standalone.sh [--config <path>] [--daemon] [--help]
#
# Environment:
#   PANGROVA_HOME        — Project root (auto-detected from script location)
#   PANGROVA_CONF_DIR    — Config directory (default: $PANGROVA_HOME/etc)
#   PANGROVA_LOG_DIR     — Log directory (default: $PANGROVA_HOME/logs)
#   JAVA_HOME          — JDK 17+ path
#   PANGROVA_JAVA_OPTS   — JVM options override (highest priority)
#
# JVM options priority (highest → lowest):
#   1. PANGROVA_JAVA_OPTS environment variable
#   2. $PANGROVA_CONF_DIR/jvm-coordinator.config file (one option per line)
#   3. Built-in defaults (includes -XX:MaxDirectMemorySize=4g for Arrow off-heap)
#
# Standalone mode starts both Coordinator and Worker in a single JVM.
# The config file must contain both coordinator.* and worker.* sections.
# ==============================================================================
set -euo pipefail

ROLE="standalone"
MAIN_CLASS="org.pangrova.standalone.PangrovaStandaloneMain"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PANGROVA_HOME="${PANGROVA_HOME:-$(cd "$SCRIPT_DIR/.." && pwd)}"
PANGROVA_CONF_DIR="${PANGROVA_CONF_DIR:-$PANGROVA_HOME/etc}"
PANGROVA_LOG_DIR="${PANGROVA_LOG_DIR:-$PANGROVA_HOME/logs}"

# --- Help ---
usage() {
    cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Start Pangrova in Standalone mode (Coordinator + Worker in a single JVM).
Intended for development and testing. The config file must contain both
coordinator.* and worker.* configuration sections.

Options:
  --config <path>   Path to YAML config file (default: \$PANGROVA_CONF_DIR/standalone.yml)
  --daemon          Run in background, write PID to \$PANGROVA_LOG_DIR/standalone.pid
  --help            Show this help message

Environment Variables:
  PANGROVA_HOME       Project root directory (auto-detected)
  PANGROVA_CONF_DIR   Config directory (default: \$PANGROVA_HOME/etc)
  PANGROVA_LOG_DIR    Log directory (default: \$PANGROVA_HOME/logs)
  JAVA_HOME         JDK installation path
  PANGROVA_JAVA_OPTS  JVM options (overrides jvm-coordinator.config)
EOF
    exit 0
}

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

# --- Resolve the packaged runtime for this role ---
# shellcheck source=pangrova-classpath.sh
source "$SCRIPT_DIR/pangrova-classpath.sh"
CLASSPATH="$(pangrova_runtime_classpath "$ROLE")"

# --- Load JVM options (three-level priority) ---
DEFAULT_JAVA_OPTS="-Xms2g -Xmx8g -XX:+UseG1GC -XX:G1HeapRegionSize=32m -XX:+ExitOnOutOfMemoryError -XX:MaxDirectMemorySize=4g -Djava.net.preferIPv4Stack=true"
# Standalone runs both Coordinator and Worker in one JVM — use coordinator JVM config for heap sizing
JVM_CONFIG_FILE="$PANGROVA_CONF_DIR/jvm-coordinator.config"

# shellcheck source=pangrova-java-options.sh
source "$SCRIPT_DIR/pangrova-java-options.sh"
pangrova_java_options "$DEFAULT_JAVA_OPTS" "$JVM_CONFIG_FILE" true

# --- Parse arguments ---
CONFIG_FILE="${PANGROVA_CONF_DIR}/standalone.yml"
CONFIG_ARGS=()
[[ -f "$CONFIG_FILE" ]] && CONFIG_ARGS=(--config "$CONFIG_FILE")

DAEMON=false
EXTRA_ARGS=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --help)   usage ;;
        --daemon) DAEMON=true; shift ;;
        --config)
            [[ $# -ge 2 && -n "$2" ]] || { echo "ERROR: --config requires a YAML path" >&2; exit 1; }
            CONFIG_ARGS=(--config "$2"); shift 2 ;;
        *)        EXTRA_ARGS+=("$1"); shift ;;
    esac
done

# --- Pre-flight checks ---
mkdir -p "$PANGROVA_LOG_DIR"

PID_FILE="$PANGROVA_LOG_DIR/standalone.pid"
if [[ -f "$PID_FILE" ]]; then
    OLD_PID=$(cat "$PID_FILE")
    if kill -0 "$OLD_PID" 2>/dev/null; then
        echo "ERROR: Standalone already running (PID $OLD_PID). Stop it first or remove $PID_FILE." >&2
        exit 1
    fi
    rm -f "$PID_FILE"
fi

# --- Start ---
echo "Starting Pangrova Standalone (Coordinator + Worker)..."
echo "  PANGROVA_HOME:     $PANGROVA_HOME"
echo "  PANGROVA_CONF_DIR: $PANGROVA_CONF_DIR"
echo "  PANGROVA_LOG_DIR:  $PANGROVA_LOG_DIR"
echo "  JAVA:            $JAVA (version $JAVA_VERSION)"
echo "  JVM_CONFIG:      ${JVM_CONFIG_FILE}$([ -f "$JVM_CONFIG_FILE" ] && echo ' (loaded)' || echo ' (not found, using defaults)')"

if [[ "$DAEMON" == "true" ]]; then
    nohup "$JAVA" "${JAVA_OPTS[@]}" -cp "$CLASSPATH" "$MAIN_CLASS" "${CONFIG_ARGS[@]+"${CONFIG_ARGS[@]}"}" "${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}" \
        > "$PANGROVA_LOG_DIR/standalone.out" 2>&1 &
    echo $! > "$PID_FILE"
    echo "  PID:             $(cat "$PID_FILE") (daemon)"
    echo "  Log:             $PANGROVA_LOG_DIR/standalone.out"
else
    exec "$JAVA" "${JAVA_OPTS[@]}" -cp "$CLASSPATH" "$MAIN_CLASS" "${CONFIG_ARGS[@]+"${CONFIG_ARGS[@]}"}" "${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}"
fi
