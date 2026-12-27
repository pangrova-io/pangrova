# Query host qualification

This standalone check starts the Rust MetaServer, an authenticated Java query Coordinator and a versioned MinIO bucket. It uses the registry interop fixture to sign and activate the tenant, its query limits, the session roster and the original four ACL records. The catalog is empty. The fixture registers a Worker through the real SDK for discovery. This local statement never dispatches a task to a Worker.

The writer must reach Ready without a JDBC data source or the legacy Coordinator registry. The check exercises authenticated SQL sessions and submits an ordinary `SHOW CATALOGS` with an explicit key. It consumes the Flight result, observes terminal drain and replays the same key. Both sides of the Rust restart require a signed-in issuer and provider, an explicit conflict on a different SQL statement, the original journal acceptance and terminal record, and a byte-for-byte read of both exact version IDs. A second Coordinator starts with a distinct enrollment, certificate and local state directory. It checks access denial, absence and the exact diagnostic history of the query without creating a local query projection.

## Run

Use JDK 17, the workspace Rust toolchain, Python 3.11 or newer and Docker. Build the client, Coordinator, S3 provider and Rust executable at the same revision. Keep the dependency classpath and all class directories unchanged until the command finishes. Run from the repository root in a shell with `JAVA_HOME` and `PATH` set for JDK 17.

```bash
set -euo pipefail
store=pangrova-metastore/pangrova-metastore-server
cargo build --locked --manifest-path "$store/Cargo.toml" -p meta-server --bin meta-server
export META_SERVER_BIN="$PWD/$store/target/debug/meta-server"
export PANGROVA_REQUIRE_META_INTEROP=1
mvn -B -pl pangrova-server/pangrova-server-coordinator -am test \
  -Dtest=RustMetaServerWorkerRegistryWatchInteropTest,CoordinatorMetaRuntimeTlsTest \
  -Dsurefire.failIfNoSpecifiedTests=false -Dpangrova.meta.server.bin="$META_SERVER_BIN"

export META_TEST_CLASSPATH_FILE="$(mktemp)"
trap 'rm -f -- "$META_TEST_CLASSPATH_FILE"' EXIT
"${PYTHON:-python3}" -B - > "$META_TEST_CLASSPATH_FILE" <<'PY'
import os
from pathlib import Path
import xml.etree.ElementTree as xml

def test_path(module, name):
    root = Path(module, "target")
    report, = (root / "surefire-reports").glob(f"TEST-*.{name}.xml")
    suite = xml.parse(report).getroot()
    if int(suite.attrib["tests"]) < 1 or any(int(suite.attrib[k]) for k in ("errors", "failures", "skipped")):
        raise SystemExit(f"Expected a complete passing report for {name}")
    return suite.find("properties/property[@name='java.class.path']").attrib["value"]

host = test_path("pangrova-server/pangrova-server-coordinator", "CoordinatorMetaRuntimeTlsTest")
client = test_path("pangrova-metastore/pangrova-metastore-client", "RustMetaServerWorkerRegistryWatchInteropTest")
provider = Path("pangrova-filesystem/pangrova-filesystem-s3/target/test-classes").resolve(strict=True)
print(os.pathsep.join([str(provider), host, client]))
PY
bash .pangrova/metastore-v17/qualification/query-host/run.sh
```

The script compiles only the qualification entry point, creates a private working directory and exits on any assertion failure. It does not edit reactor outputs. The original registry test keeps its full catalog, scope, watch, lease and recovery checks. The optional host qualification runs separately from that test.
