#!/usr/bin/env python3
"""Build, package and detach-sign an exact-SHA Pangrova MetaServer release."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import meta_release  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    assembly = commands.add_parser("assemble", help="Build and package the deterministic release archive")
    assembly.add_argument("--project", type=Path, required=True)
    assembly.add_argument("--source", required=True, help="Exact 40-character source commit")
    assembly.add_argument("--output", type=Path, required=True)
    assembly.add_argument("--binary", type=Path, help="Already-built meta-server executable; otherwise cargo builds it")
    assembly.add_argument("--target", choices=sorted(meta_release.TARGETS))
    assembly.add_argument("--tag", help="Optional v-prefixed release tag")
    assembly.add_argument("--candidate", action="store_true")
    assembly.add_argument("--cargo", default="cargo")

    signing = commands.add_parser("sign", help="Create a detached ssh-keygen Ed25519 signature for an archive")
    signing.add_argument("--archive", type=Path, required=True)
    signing.add_argument("--key", type=Path, required=True,
                         help="Operator-provided private key path; never stored in the repository")
    signing.add_argument("--namespace", default=meta_release.SIGNATURE_NAMESPACE)

    args = parser.parse_args()
    try:
        if args.command == "assemble":
            result = meta_release.assemble(
                args.project, args.source, args.output, binary=args.binary,
                target=args.target, tag=args.tag, candidate=args.candidate, cargo=args.cargo,
            )
            print(json.dumps(result, sort_keys=True, indent=2))
        else:
            signature = meta_release.sign_archive(args.archive, args.key, args.namespace)
            print(json.dumps({
                "archive": str(args.archive.resolve()),
                "signature": str(signature.resolve()),
                "namespace": args.namespace,
            }, sort_keys=True, indent=2))
    except meta_release.ReleaseError as error:
        print(f"meta-release: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
