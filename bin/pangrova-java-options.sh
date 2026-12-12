#!/usr/bin/env bash
# Source-only JVM argument construction for the packaged role launchers.
pangrova_java_options() {
    local defaults="$1" config="$2" requires_arrow="$3"
    local line expanded log_placeholder='\$\{PANGROVA_LOG_DIR(:-logs)?\}'
    local -a words=()
    JAVA_OPTS=()

    # The environment override is a whitespace-separated list, whereas the
    # shipped JVM configuration specifies exactly one argument per line.
    if [[ -n "${PANGROVA_JAVA_OPTS:-}" || ! -f "$config" ]]; then
        while IFS= read -r line; do
            IFS=$' \t\n' read -r -a words <<< "$line"
            JAVA_OPTS+=("${words[@]+"${words[@]}"}")
        done <<< "${PANGROVA_JAVA_OPTS:-$defaults}"
    else
        while IFS= read -r line || [[ -n "$line" ]]; do
            line="${line%%#*}"
            line="${line#"${line%%[![:space:]]*}"}"
            line="${line%"${line##*[![:space:]]}"}"
            [[ -n "$line" ]] || continue
            expanded=""
            while [[ "$line" =~ $log_placeholder ]]; do
                expanded+="${line%%"${BASH_REMATCH[0]}"*}$PANGROVA_LOG_DIR"
                line="${line#*"${BASH_REMATCH[0]}"}"
            done
            JAVA_OPTS+=("$expanded$line")
        done < "$config"
    fi

    # Arrow's direct-buffer view and Netty's native channel access remain
    # necessary when a role overrides the packaged memory configuration.
    if [[ "$requires_arrow" == true ]]; then
        JAVA_OPTS+=(--add-opens=java.base/java.nio=ALL-UNNAMED
                    --add-opens=java.base/sun.nio.ch=ALL-UNNAMED)
    fi
    JAVA_OPTS+=("-DPANGROVA_LOG_DIR=$PANGROVA_LOG_DIR" "-DPANGROVA_ROLE=$ROLE")
    if [[ -f "$PANGROVA_CONF_DIR/logback.xml" ]]; then
        JAVA_OPTS=("-Dlogback.configurationFile=$PANGROVA_CONF_DIR/logback.xml" "${JAVA_OPTS[@]}")
    fi
}
