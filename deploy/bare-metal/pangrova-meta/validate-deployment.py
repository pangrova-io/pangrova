#!/usr/bin/env python3
"""Command-line entry point for MetaServer zero-PG deployment validation."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from meta_deployment import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
