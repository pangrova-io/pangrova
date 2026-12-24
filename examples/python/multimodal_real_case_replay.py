"""Opt-in exact source replay for the eight retained industry cases.

No downloader, new service endpoint, or production-qualification claim. Seven
cases use the original governed current-version FILE workflow; C06 retains its
independent installed SDK/LeRobot local TLS qualification.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import uuid

from pangrova.files import FileSpace

from multimodal_corpus import load_manifest, read_corpus_report

_EXAMPLES = Path(__file__).resolve().parent
_CASES = {
    "C01": "multimodal_iceberg_manuals.py",
    "C02": "multimodal_hubble_pair.py",
    "C03": "multimodal_published_scan.py",
    "C04": "multimodal_librispeech.py",
    "C05": "multimodal_mdn_video.py",
    "C06": None,  # Separate original installed SDK / LeRobot local TLS path.
    "C10": "qualify_visa.py",
    "C11": "multimodal_eurosat.py",
}
_PCB3_NORMAL = "pcb3/Data/Images/Normal/0854.JPG"
_PCB3_DEFECT = "pcb3/Data/Images/Anomaly/004.JPG"
_PCB3_MEMBERS = {
    _PCB3_NORMAL: "a1a857e2f380ac7da04086cef2d769f29ce1be9e65f457ffbb23bf56d7efafa8",
    _PCB3_DEFECT: "592e4588daadf77158dad0561872ee43a5042ff825173d929e054b063f5fc142",
    "pcb3/Data/Masks/Anomaly/004.png": "8ea41a51796297a5b5abaf2ebda17010e2e3f5e48b2bba8aac9d83df87dad5b9",
}
_MAX_SEMANTIC_REPORT = 128 * 1024
_STEP_TIMEOUT = 600


def _json_bytes(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=True, separators=(",", ":")) + "\n").encode("ascii")


def _digest_file(path):
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as source:
        while block := source.read(64 * 1024):
            size += len(block)
            digest.update(block)
    return size, digest.hexdigest()


def _read_json(path, bound):
    with path.open("rb") as source:
        raw = source.read(bound + 1)
    if len(raw) > bound:
        raise ValueError("Original local evidence exceeds its byte bound")
    return json.loads(raw)


def _invoke(label, script, *args):
    completed = subprocess.run([sys.executable, str(script), *map(str, args)],
                               capture_output=True, timeout=_STEP_TIMEOUT)
    if completed.returncode != 0:
        # Do not print arbitrary peer responses, upload credentials or source paths.
        raise RuntimeError(f"Original case {label} failed; inspect the original qualifier separately")
    if len(completed.stdout) > _MAX_SEMANTIC_REPORT:
        raise ValueError("Original case response exceeds its evidence budget")
    return completed.stdout


def _semantic(case, directory, work, label):
    arguments = ["verify", "--directory", directory]
    if case == "C04":
        arguments += ["--nemo-manifest", work / f"{label}-nemo.jsonl"]
    elif case == "C10":
        arguments += ["--expected-report", work / "visa-expected.json"]
    observed = json.loads(_invoke(label, _EXAMPLES / _CASES[case], *arguments))
    if type(observed) is not dict or not observed:
        raise ValueError("Original source qualifier did not return semantic evidence")
    return observed


def _require_pcb3_capture(path):
    """Select only the actually qualified pinned PCB3 members, not the other default selection."""
    capture = _read_json(path, _MAX_SEMANTIC_REPORT)
    if (type(capture) is not dict or capture.get("member_sha256") != _PCB3_MEMBERS
            or capture.get("archive_etag") != '"05c830591a1172938cb714895c9e0cfb-113"'
            or capture.get("archive_size") != 1_929_840_640
            or capture.get("archive_release") != "VisA_20220922"):
        raise ValueError("Use the independently acquired exact PCB3 archive capture")


def _fingerprints(directory, manifest, space):
    members = {}
    for item in load_manifest(directory, manifest, space):
        size, digest = _digest_file(item.local)
        members[item.path] = {"size": size, "sha256": digest, "mimeType": item.mime_type}
    return members


def _require_report(expected, report, space, prefix):
    observed = read_corpus_report(report, space, expected_prefix=prefix)
    actual = {member.relative: {"size": member.version.size, "sha256": member.sha256,
                                "mimeType": member.version.content_type} for member in observed}
    if actual != expected:
        raise ValueError("Original FILE receipt differs from the independently hashed prepared source")


def _write_report(work, result):
    path = work / "real-case-evidence.json"
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "wb") as output:
        output.write(_json_bytes(result))
        output.flush()
        os.fsync(output.fileno())
    return path


def replay_case(case, source, work, *, space=None, worker_origins=(), official_split=None, capture_manifest=None):
    if case not in _CASES:
        raise ValueError("Choose one of the eight retained original-source cases")
    if case == "C06":
        if space is not None or worker_origins or official_split is not None or capture_manifest is not None:
            raise ValueError("C06 is the independent local LeRobot SDK path, not the FILE upload path")
    else:
        if not isinstance(space, FileSpace) or space.kind != "stages" or not worker_origins:
            raise ValueError("FILE cases require the original authorized Stage and Worker origins")
        if not os.environ.get("PANGROVA_URL") or not os.environ.get("PANGROVA_TOKEN"):
            raise ValueError("FILE cases require explicit original SDK connection settings")
        if case == "C10":
            if official_split is None or capture_manifest is None:
                raise ValueError("C10 requires the original pinned split and exact PCB3 acquisition capture")
            _require_pcb3_capture(capture_manifest)
        elif official_split is not None or capture_manifest is not None:
            raise ValueError("Only C10 accepts a publisher split and acquisition capture")
    source = source.resolve(strict=True)
    work.mkdir(mode=0o700)
    if case == "C06":
        entry = (_EXAMPLES.parents[1] / "pangrova-client/pangrova-client-python/acceptance/lerobot_real_so101.py")
        observed = json.loads(_invoke("LeRobot", entry, source))
        if (type(observed) is not dict or observed.get("source") != "legalaspro/so101_pickplace_auto_v1"
                or observed.get("revision") != "5f6a8322afe3a65ac82388bbdae08f3924e68339"
                or observed.get("transport") != "installed Pangrova SDK + local TLS fixture"
                or observed.get("license") != "Apache-2.0" or observed.get("episodes") != [0, 1]
                or observed.get("episode_lengths") != [621, 617]
                or observed.get("frame_ids") != [620, 621, 0, 1237, 619, 622]
                or observed.get("telemetry_rows") != 6 or observed.get("decoded_rgb_hashes") != 12
                or observed.get("ordered_packet_windows") != 4 or observed.get("changed_root_rejected") is not True):
            raise ValueError("Original LeRobot evidence is incomplete")
        return _write_report(work, {"case": case, "qualification": "original-source-local-lerobot-sdk-tls",
                                    "production_acceptance": False, "original_semantics": observed})
    prepared, manifest, receipt = work / "prepared", work / "source-files.json", work / "file-report.json"
    if case == "C10":
        prepare = ["prepare", "--source-root", source, "--official-split", official_split,
                   "--capture-manifest", capture_manifest, "--normal", _PCB3_NORMAL, "--defect", _PCB3_DEFECT,
                   "--report", work / "visa-expected.json"]
    else:
        prepare = ["prepare", "--source", source]
    _invoke("prepare", _EXAMPLES / _CASES[case], *prepare, "--directory", prepared, "--manifest", manifest)
    manifest_digest = _digest_file(manifest)[1]
    initial = _fingerprints(prepared, manifest, space)
    baseline = _semantic(case, prepared, work, "baseline")
    if _digest_file(manifest)[1] != manifest_digest or _fingerprints(prepared, manifest, space) != initial:
        raise ValueError("Original prepared source changed during independent semantic verification")
    prefix = f"real-{case.lower()}-{uuid.uuid4().hex}"
    connection = ["--catalog", space.catalog, "--schema", space.schema, "--stage", space.space,
                  "--prefix", prefix, "--report", receipt]
    for worker in worker_origins:
        connection += ["--worker-origin", worker]
    corpus = _EXAMPLES / "multimodal_corpus.py"
    _invoke("FILE upload", corpus, *connection, "--source-dir", prepared, "--manifest", manifest,
            "--receipt-dir", work / "upload-receipts")
    _require_report(initial, receipt, space, prefix)
    receipt_digest = _digest_file(receipt)[1]
    semantic_digest = hashlib.sha256(_json_bytes(baseline)).hexdigest()
    restored_evidence = []
    for label in ("restore-1", "restore-2"):
        target = work / label
        if _digest_file(receipt)[1] != receipt_digest or _digest_file(manifest)[1] != manifest_digest:
            raise ValueError("Original local manifest or FILE report changed")
        _invoke(label, corpus, *connection, "--restore-to", target)
        if (_fingerprints(target, manifest, space) != initial or _semantic(case, target, work, label) != baseline
                or _digest_file(receipt)[1] != receipt_digest or _digest_file(manifest)[1] != manifest_digest
                or _fingerprints(target, manifest, space) != initial):
            raise ValueError("Original restored bytes, receipt or independent semantic result differ")
        restored_evidence.append({"directory": label, "members": len(initial), "semantic_sha256": semantic_digest})
    return _write_report(work, {
        "case": case, "qualification": "original-source-current-file-two-independent-restores",
        "production_acceptance": False, "stage": {"catalog": space.catalog, "schema": space.schema, "space": space.space},
        "prefix": prefix, "source_manifest_sha256": manifest_digest,
        "file_report_sha256": receipt_digest, "prepared_members": initial,
        "original_semantics": baseline, "restores": restored_evidence,
    })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=tuple(_CASES), required=True)
    parser.add_argument("--source", type=Path, required=True, help="Already lawfully acquired original file/directory")
    parser.add_argument("--work-dir", type=Path, required=True, help="New private local evidence directory")
    for name in ("catalog", "schema", "stage"):
        parser.add_argument("--" + name)
    parser.add_argument("--worker-origin", action="append", default=[])
    parser.add_argument("--official-split", type=Path)
    parser.add_argument("--capture-manifest", type=Path)
    args = parser.parse_args()
    parts = (args.catalog, args.schema, args.stage)
    if any(parts) and not all(parts):
        parser.error("Supply all three Stage names")
    try:
        report = replay_case(args.case, args.source, args.work_dir,
                             space=FileSpace("stages", *parts) if all(parts) else None,
                             worker_origins=args.worker_origin, official_split=args.official_split,
                             capture_manifest=args.capture_manifest)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        raise SystemExit("Original source replay did not qualify; keep the private work directory for inspection") from None
    print(f"Verified {args.case}; private evidence: {report.name} (not production acceptance)")


if __name__ == "__main__":
    main()
