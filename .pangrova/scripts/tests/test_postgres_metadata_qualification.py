"""Prove that the independent metadata report gate rejects incomplete evidence."""

import importlib.util
import io
from pathlib import Path
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "qualify-postgres-metadata.py"
SPEC = importlib.util.spec_from_file_location("qualify_postgres_metadata", SCRIPT)
QUALIFICATION = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(QUALIFICATION)


class PostgresMetadataQualificationTest(unittest.TestCase):
    def test_exact_report_only(self):
        report = (
            '<testsuite name="Owner" tests="2" failures="0" errors="0" skipped="0">'
            '<properties><property name="pangrova.test.postgres.fixed16" value="true"/></properties>'
            '<testcase name="one" classname="Owner"/><testcase name="two" classname="Owner"/>'
            '</testsuite>'
        )
        QUALIFICATION.require_report(io.StringIO(report), "Owner", ("one", "two"))
        for old, new in (
            ('name="two"', 'name="one"'),
            ('tests="2"', 'tests="1"'),
            ('skipped="0"', 'skipped="1"'),
            ('errors="0"', 'errors="1"'),
            ('failures="0"', 'failures="1"'),
            ('value="true"', 'value="false"'),
            ('name="two" classname="Owner"/>', 'name="two" classname="Owner"><skipped/></testcase>'),
            ('name="two" classname="Owner"', 'name="two" classname="Other"'),
            ('<testcase name="two" classname="Owner"/>', ''),
        ):
            with self.subTest(old=old, new=new), self.assertRaises(ValueError):
                QUALIFICATION.require_report(io.StringIO(report.replace(old, new)), "Owner", ("one", "two"))
        with self.assertRaises(FileNotFoundError):
            QUALIFICATION.require_report(SCRIPT.with_name("absent-postgres-report.xml"), "Owner", ("one", "two"))


if __name__ == "__main__":
    unittest.main()
