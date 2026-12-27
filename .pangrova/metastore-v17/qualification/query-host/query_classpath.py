"""Select the dedicated QUERY test runtime and reject unexpected bundled database code."""

import os
from pathlib import Path
import re
import sys
from zipfile import ZipFile


EXCLUDED = re.compile(
    r"pangrova-metastore-(?:[a-z]+-postgresql|jdbc-(?:api|support)|migrations)"
    r"|postgresql|testcontainers-(?:jdbc|postgresql)|HikariCP|flyway-core"
)
FORBIDDEN = re.compile(
    r"(?:META-INF/versions/[0-9]+/)?(?:org/pangrova/persistence/(?:jdbc|[^/]+/postgresql)/"
    r"|org/postgresql/|com/zaxxer/hikari/|org/flywaydb/|META-INF/pangrova/schema-migrations\.tsv$)"
)


def runtime(source: Path):
    for entry in dict.fromkeys(source.read_text(encoding="utf-8").strip().split(os.pathsep)):
        if not entry:
            continue
        path = Path(entry)
        if not path.is_absolute():
            raise ValueError(f"Expected an absolute classpath entry, got {entry!r}")
        if path.name == "test-classes" and not path.exists():
            # Surefire also records test output directories for modules with no tests.
            continue
        path = path.resolve(strict=True)
        if any(EXCLUDED.fullmatch(segment) for segment in path.parts):
            continue
        if path.is_dir():
            check(path, (item.relative_to(path).as_posix() for item in path.rglob("*") if item.is_file()))
        else:
            with ZipFile(path) as archive:
                check(path, archive.namelist())
        yield str(path)


def check(path: Path, names):
    for name in names:
        if FORBIDDEN.match(name):
            raise ValueError(f"Database code in QUERY runtime {path.name}: {name}")


if __name__ == "__main__":
    entries = list(runtime(Path(sys.argv[1])))
    if not entries:
        raise SystemExit("Empty QUERY runtime")
    print(os.pathsep.join(entries))
