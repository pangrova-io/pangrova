---
title: "Configuration"
description: "Configuration syntax, priority, environment variables, and validation"
---

# Configuration

How Pangrova configuration is structured, layered, and validated.


## Configuration Syntax

Coordinator and worker processes read a single YAML file (passed via
`--config <path>` on the startup scripts in `bin/`). Nested YAML keys are
flattened to dot-separated configuration keys:

```yaml
coordinator:
  port: 8080        # → coordinator.port
  query:
    timeout: "5m"   # → coordinator.query.timeout
```

A dotted key and the nested mapping that produces it name the same configuration key, so one
file may not write both forms: `coordinator.port: 8090` beside a `coordinator:` block that also
sets `port` would otherwise resolve to whichever the YAML happens to list last. Startup fails
instead, reporting the key and both locations without printing the values. Repeating a key
inside one mapping is rejected the same way. Writing the dotted form in `--config` to override a
nested value from the bundled default file remains supported — only a single document has to be
unambiguous.

All YAML values support environment variable substitution:

```yaml
# Required variable — startup fails if not set
metadata:
  jdbc-url: "jdbc:postgresql://${PANGROVA_DB_HOST}:5432/pangrova_meta"

# Optional variable with fallback default
coordinator:
  id: "${HOSTNAME:-coordinator-0}"
```

Duration values use human-readable suffixes: `500ms`, `30s`, `5m`, `1h`, `2d`
(ISO-8601 `PT...` form is also accepted; a bare number is interpreted as
milliseconds).

Byte sizes are expressed as plain numbers (e.g. `536870912`).

### Supported Value Types

Typed `ConfigOption<T>` definitions live in the `pangrova-config` module
(`CoordinatorOptions`, `WorkerOptions`, `CommonOptions`). Supported types:
`string`, `int`, `long`, `boolean`, `double`, `duration`, and `enum`.

---

## Configuration Priority

The selected YAML file supplies explicit values; omitted settings use the typed defaults. Environment references apply where the YAML declares a placeholder. Do not assume an arbitrary environment variable is translated into a hyphenated configuration key.

### PANGROVA_* Environment Variable Overrides

Use explicit placeholders such as:

```yaml
coordinator:
  port: "${PANGROVA_COORDINATOR_PORT:-8080}"
  internal-auth-secret: "${PANGROVA_INTERNAL_AUTH_SECRET}"
```

Validate the resolved configuration against the typed loader and avoid exposing secret values.
---

## Configuration Validation

At startup, required options and numeric ranges are validated by
`ConfigValidator` (typed constraints: required, int range, long range).
Violations produce a startup error that names the offending key.

Additionally, `security.auth.type` must be set whenever `security.enabled=true`,
and worker registration requires `worker.coordinator-url`.

---

## Environment Variables (bin/ scripts)

Environment variables understood by the launch scripts in `bin/`:

| Variable | Default | Description |
|----------|---------|-------------|
| `PANGROVA_HOME` | (auto-detected from script location) | Installation root |
| `PANGROVA_CONF_DIR` | `$PANGROVA_HOME/etc` | Configuration directory |
| `PANGROVA_LOG_DIR` | `$PANGROVA_HOME/logs` | Log and PID file directory. Packaged role launchers preserve spaces and ampersands in this path when expanding JVM configuration entries. |
| `PANGROVA_JAVA_OPTS` | — | Override all JVM options |
| `PANGROVA_ROLE` | — | Logback role property; process selection uses the explicit `pangrova.sh start <role>` argument |
| `PANGROVA_COORDINATOR_URL` | — | Coordinator URL (worker registration, CLI) |
| `JAVA_HOME` | (system) | Path to a JDK 17+ installation |

Any `PANGROVA_*` variable not listed above is interpreted as a configuration
override per the rules above (e.g. `PANGROVA_COORDINATOR_PORT`).

The external shuffle service is a separate process with its own strict YAML schema; it does
not merge the Coordinator or Worker files and does not use the `PANGROVA_*` dot-path
overrides. See [External Shuffle Service](shuffle-service.md).
