#!/usr/bin/env python3
"""Verify a Pangrova MetaServer release archive, provenance and detached signature."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import meta_release  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--source", required=True, help="Expected exact 40-character source commit")
    parser.add_argument("--source-tree", help="Expected exact 40-character source tree")
    parser.add_argument("--target", choices=sorted(meta_release.TARGETS))
    parser.add_argument("--tag")
    parser.add_argument("--expected-sha256")
    parser.add_argument("--signature", type=Path)
    parser.add_argument("--allowed-signers", type=Path)
    parser.add_argument("--signer-identity")
    parser.add_argument("--unsigned", action="store_true",
                        help="Explicitly verify structural content without a detached signature (candidate only)")
    args = parser.parse_args()
    try:
        if args.unsigned:
            if args.signature or args.allowed_signers or args.signer_identity:
                parser.error("--unsigned cannot be combined with signature verification arguments")
            require_signature = False
        else:
            if not args.signature or not args.allowed_signers or not args.signer_identity:
                raise meta_release.ReleaseError(
                    "detached signature verification is required: supply --signature, "
                    "--allowed-signers and --signer-identity, or explicit --unsigned for a candidate archive"
                )
            require_signature = True
        summary = meta_release.verify_release(
            args.archive.resolve(),
            expected_source=args.source,
            expected_source_tree=args.source_tree,
            expected_target=args.target,
            expected_tag=args.tag,
            expected_sha256=args.expected_sha256,
            signature=args.signature.resolve() if args.signature else None,
            allowed_signers=args.allowed_signers.resolve() if args.allowed_signers else None,
            signer_identity=args.signer_identity,
            require_signature=require_signature,
        )
        print(json.dumps(summary, sort_keys=True, indent=2))
    except meta_release.ReleaseError as error:
        print(f"meta-release verification failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
