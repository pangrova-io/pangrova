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
from pangrova.files import FileClient, FileLocation, FileRangeCheckpoint, MultipartReceipt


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
        _sync_directory(path.parent)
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


def consume_file(files, version, consume, *, checkpoint=None, commit=None, window_bytes=64 * 1024 * 1024):
    """Consume exactly the original current version in fresh bounded windows.

    The optional external commit callback receives a candidate only after
    a full window is consumed and the conditional read has closed. It owns
    the durable sink/offset transaction. Never advance on a partial window.
    """
    checkpoint = FileRangeCheckpoint.begin(version) if checkpoint is None else checkpoint
    if checkpoint.version != version:
        raise ValueError("Checkpoint must refer to the original FILE version")
    if version.size == 0:
        # Preserve the actual conditional empty-object request: an empty
        # local range alone is not evidence of the observed current object.
        with files.open_range(version) as chunks:
            for chunk in chunks:
                raise RuntimeError("Empty FILE returned unexpected content")
        return 0
    while not checkpoint.complete:
        start, stop = checkpoint.next_window(window_bytes)
        position = start
        with files.open_checkpoint(checkpoint, max_bytes=window_bytes) as chunks:
            for chunk in chunks:
                consume(chunk)
                position += len(chunk)
        if position != stop:
            raise RuntimeError("Consumed byte count differs from exact FILE window")
        checkpoint = checkpoint.advance(start, stop)
        if commit is not None:
            commit(checkpoint)
    return checkpoint.next_offset


def _sync_directory(directory: Path):
    descriptor = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def download_checkpointed(files, location, directory: Path, *, resume=False, window_bytes=64 * 1024 * 1024):
    """Download the original complete FILE into one private, single-writer POSIX directory.

    Commit bytes before the cursor; reconcile only the uncommitted tail after
    interruption. Publish the final payload by rename only after exact coverage.
    The directory and saved state belong to the external application.
    """
    if type(window_bytes) is not int or not 1 <= window_bytes <= 64 * 1024 * 1024:
        raise ValueError("FILE window size must be 1 to 64 MiB in bytes")
    directory = Path(directory)
    partial, output, state = (directory / name for name in ("payload.part", "payload", "checkpoint.json"))
    if resume:
        checkpoint = FileRangeCheckpoint.from_dict(json.loads(state.read_text(encoding="utf-8")))
        version = checkpoint.version
        if version.location != location or checkpoint.start != 0 or checkpoint.stop != version.size:
            raise ValueError("Resume requires the original complete FILE checkpoint")
        if output.exists():
            if partial.exists() or not checkpoint.complete or output.stat().st_size != version.size:
                raise ValueError("Published payload and checkpoint disagree")
            return version
        if partial.stat().st_size < checkpoint.next_offset:
            raise ValueError("Local payload is shorter than its durable checkpoint")
        sink = partial.open("r+b")
    else:
        version = files.stat(location)
        checkpoint = FileRangeCheckpoint.begin(version)
        directory.mkdir(mode=0o700)
        _sync_directory(directory.parent)
        sink = partial.open("x+b")

    with sink:
        if resume:
            # This is only the dedicated unfinished payload, never a published
            # output. A crash may leave bytes beyond the application's cursor.
            sink.truncate(checkpoint.next_offset)
            sink.seek(checkpoint.next_offset)
        else:
            sink.flush()
            os.fsync(sink.fileno())
            durable_receipt(state, checkpoint)

        def consume(chunk):
            if sink.write(chunk) != len(chunk):
                raise IOError("Incomplete application output")

        def commit(candidate):
            sink.flush()
            os.fsync(sink.fileno())
            durable_receipt(state, candidate)

        count = consume_file(files, version, consume, checkpoint=checkpoint,
                             commit=commit, window_bytes=window_bytes)
        if count != version.size:
            raise RuntimeError("Downloaded byte count differs from observed current version")
        sink.flush()
        os.fsync(sink.fileno())
    os.replace(partial, output)
    _sync_directory(directory)
    return version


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
    for mode in ("download-checkpointed", "resume-download"):
        command = commands.add_parser(mode)
        command.add_argument("--directory", type=Path, required=True,
                             help="Dedicated private single-writer directory containing payload and checkpoint")
        command.add_argument("--window-bytes", type=int, default=64 * 1024 * 1024)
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
        elif args.mode in ("download-checkpointed", "resume-download"):
            version = download_checkpointed(files, location, args.directory,
                            resume=args.mode == "resume-download", window_bytes=args.window_bytes)
            print(f"Published {version.size} bytes in the local payload")
        else:
            version = files.stat(location)
            digest = hashlib.sha256()
            # Never overwrite a local file. A partial output remains visible
            # after failure; the application may reconcile its own offset.
            with args.output.open("xb") as output:
                def write_chunk(chunk):
                    if output.write(chunk) != len(chunk):
                        raise IOError("Incomplete application output")
                    digest.update(chunk)
                count = consume_file(files, version, write_chunk)
            if count != version.size:
                raise RuntimeError("Downloaded byte count differs from observed current version")
            print(f"Downloaded {count} bytes; SHA256 {digest.hexdigest()}")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        # URLs and receipt tokens are never rendered in diagnostics.
        raise SystemExit("FILE operation failed: " + type(error).__name__) from None
