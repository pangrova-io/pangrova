"""Execute one SQL file using the Python SDK and an optional bounded Arrow IPC sink."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path

from pangrova import Client


MAX_SQL_BYTES = 16 * 1024 * 1024


def execute(client, sql_file: Path, output: Path | None, receipt: Path | None):
    with sql_file.open("rb") as source:
        raw = source.read(MAX_SQL_BYTES + 1)
    if len(raw) > MAX_SQL_BYTES:
        raise ValueError("SQL file exceeds the example's 16 MiB bound")
    sql = raw.decode("utf-8")
    if receipt is not None and receipt.exists():
        raise FileExistsError("Execution receipt already exists")
    # Acquire an exclusive output path before issuing SQL, matching CLI
    # ownership. A partial output remains for explicit diagnosis; no success
    # receipt is written until the sink and terminal query both succeeded.
    with ExitStack() as resources:
        target = resources.enter_context(output.open("xb")) if output is not None else None
        query = resources.enter_context(client.submit(sql))
        with query.batches() as batches:
            if target is not None and batches.schema is not None:
                import pyarrow.ipc as ipc
                with ipc.new_stream(target, batches.schema) as writer:
                    for batch in batches:
                        writer.write_batch(batch)
            else:
                for batch in batches:
                    print(batch)
            terminal = batches.terminal_status
            if terminal is None or terminal.state != "FINISHED":
                raise RuntimeError("Query did not finish")
        if target is not None:
            target.flush()
            os.fsync(target.fileno())
    # Output close may itself fail; it happens before writing the receipt.
    result = {"queryId": query.query_id, "state": "FINISHED",
              "sqlSha256": hashlib.sha256(raw).hexdigest(), "resultConsumed": True}
    if receipt is not None:
        with receipt.open("x", encoding="utf-8") as destination:
            json.dump(result, destination, separators=(",", ":"))
            destination.write("\n")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", type=Path, required=True)
    parser.add_argument("--output", type=Path, help="New Arrow IPC stream file")
    parser.add_argument("--execution-receipt", type=Path, help="New nonsensitive success receipt")
    parser.add_argument("--catalog")
    parser.add_argument("--schema")
    parser.add_argument("--query-timeout", type=float, default=1800)
    args = parser.parse_args()
    with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"],
                catalog=args.catalog, schema=args.schema, query_timeout=args.query_timeout,
                ca_file=os.environ.get("PANGROVA_REST_CA"),
                flight_ca_file=os.environ.get("PANGROVA_FLIGHT_CA"),
                flight_certificate_file=os.environ.get("PANGROVA_FLIGHT_CERT"),
                flight_key_file=os.environ.get("PANGROVA_FLIGHT_KEY")) as client:
        result = execute(client, args.file, args.output, args.execution_receipt)
        print("Finished query " + result["queryId"])


if __name__ == "__main__":
    main()
