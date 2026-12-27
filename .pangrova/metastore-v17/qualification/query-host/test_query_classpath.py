"""Boundary checks for the two-process qualification runtime."""

import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from zipfile import ZipFile

from query_classpath import runtime


class QueryClasspathTest(unittest.TestCase):
    def setUp(self):
        workspace = TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name).resolve()
        self.source = self.root / "classpath"

    def select(self, *entries):
        self.source.write_text(os.pathsep.join(map(str, entries)), encoding="utf-8")
        return list(runtime(self.source))

    def test_reactor_and_dependency_entries(self):
        keep = self.root / "pangrova-metastore-query-api" / "target" / "classes"
        keep.mkdir(parents=True)
        entries = [keep]
        for artifact in ("pangrova-metastore-query-postgresql", "pangrova-metastore-jdbc-api",
                         "pangrova-metastore-jdbc-support", "pangrova-metastore-migrations"):
            classes = self.root / artifact / "target" / "classes"
            classes.mkdir(parents=True)
            entries.append(classes)
        for artifact in ("postgresql", "testcontainers-postgresql", "testcontainers-jdbc", "flyway-core", "HikariCP"):
            jar = self.root / artifact / "1.0" / f"{artifact}-1.0.jar"
            jar.parent.mkdir(parents=True)
            with ZipFile(jar, "w"):
                pass
            entries.append(jar)
        self.assertEqual(self.select(*entries, keep, ""), [str(keep)])

    def test_unexpected_jar_and_class_directory_fail_closed(self):
        unknown = self.root / "bundled.jar"
        for resource in ("org/pangrova/persistence/query/postgresql/Store.class",
                         "META-INF/versions/17/org/postgresql/Driver.class",
                         "org/pangrova/persistence/jdbc/api/Control.class",
                         "META-INF/pangrova/schema-migrations.tsv"):
            with self.subTest(resource=resource):
                with ZipFile(unknown, "w") as archive:
                    archive.writestr(resource, b"")
                with self.assertRaisesRegex(ValueError, "Database code"):
                    self.select(unknown)
                entry = self.root / resource
                entry.parent.mkdir(parents=True, exist_ok=True)
                entry.touch()
                with self.assertRaisesRegex(ValueError, "Database code"):
                    self.select(self.root)
                entry.unlink()
