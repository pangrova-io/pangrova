"""Stream one governed Stage/Volume file, with exact version and bounded memory.

Requires an actual configured Pangrova deployment and operator-approved
Worker FILE origins. Upload uses the existing signed multipart API.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import tempfile

from pangrova import Client
from pangrova.files import FileClient, FileLocation, MultipartReceipt


def durable_receipt(path: Path, receipt):
    """Replace caller-owned receipt atomically; never print its bearer token."""
    descriptor, name = tempfile.mkstemp(prefix=path.name + ".", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as target:
            json.dump(receipt.to_dict(), target, separators=(",", ":"))
            target.flush()
            os.fsync(target.fileno())
        os.replace(name, path)
        # Persist rename on systems supporting directory fsync.
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def upload_source(files, location, source, receipt_path: Path, *, content_type=None, resume=False):
    """One content-bound upload using the same caller-owned durable receipt in each example."""
    save = lambda value: durable_receipt(receipt_path, value)
    if resume:
        receipt = MultipartReceipt.from_dict(json.loads(receipt_path.read_text(encoding="utf-8")))
        if receipt.location != location or receipt.source_manifest is None:
            raise ValueError("Resume requires the original content-bound FILE receipt")
        receipt.require_active()
        source.seek(receipt.accepted_bytes)
    else:
        if receipt_path.exists():
            raise ValueError("Choose a new receipt path; do not overwrite prior unresolved upload")
        total = os.fstat(source.fileno()).st_size
        receipt = files.begin_upload(location, total_bytes=total, content_type=content_type)
        save(receipt)
        receipt = files.bind_upload_source(receipt, source, save)
    while receipt.accepted_bytes < receipt.total_bytes:
        receipt = files.upload_next_part(receipt, source, save)
    return files.complete_upload(receipt, save), receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kind", choices=["stages", "volumes"], required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--space", required=True)
    parser.add_argument("--path", required=True)
    parser.add_argument("--worker-origin", action="append", required=True)
    commands = parser.add_subparsers(dest="mode", required=True)
    upload = commands.add_parser("upload")
    upload.add_argument("--source", type=Path, required=True)
    upload.add_argument("--content-type", required=True)
    upload.add_argument("--receipt", type=Path, required=True,
                        help="New private caller-owned receipt path; preserve after uncertainty")
    resume = commands.add_parser("resume-upload")
    resume.add_argument("--source", type=Path, required=True)
    resume.add_argument("--receipt", type=Path, required=True,
                        help="Original content-bound private receipt without an uncertain attempt")
    download = commands.add_parser("download")
    download.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    location = FileLocation(args.kind, args.catalog, args.schema, args.space, args.path)
    with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"],
                ca_file=os.environ.get("PANGROVA_REST_CA")) as client:
        files = FileClient(client, worker_origins=args.worker_origin,
                           ca_file=os.environ.get("PANGROVA_FILE_CA"))
        if args.mode in ("upload", "resume-upload"):
            with args.source.open("rb") as source:
                version, receipt = upload_source(files, location, source, args.receipt,
                        content_type=getattr(args, "content_type", None), resume=args.mode == "resume-upload")
            print(f"Uploaded {version.size} bytes; current version {version.version}; "
                  f"client source SHA256 {receipt.source_manifest.sha256}")
            # Keep the attempted-completion receipt for reconciliation/audit.
            # Save version separately in the application's own state.
        else:
            version = files.stat(location)
            digest = hashlib.sha256()
            count = 0
            # Never overwrite a local file. A partial output remains visible
            # after failure; the application may reconcile its own offset.
            with args.output.open("xb") as output, files.open_range(version) as chunks:
                for chunk in chunks:
                    output.write(chunk)
                    digest.update(chunk)
                    count += len(chunk)
            if count != version.size:
                raise RuntimeError("Downloaded byte count differs from observed current version")
            print(f"Downloaded {count} bytes; SHA256 {digest.hexdigest()}")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        # URLs and receipt tokens are never rendered in diagnostics.
        raise SystemExit("FILE operation failed: " + type(error).__name__) from None
