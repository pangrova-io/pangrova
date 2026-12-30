"""Prove that the independent metadata report gate rejects incomplete evidence."""

import importlib.util
import io
from pathlib import Path
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "qualify-metastore-authority.py"
SPEC = importlib.util.spec_from_file_location("qualify_metastore_authority", SCRIPT)
QUALIFICATION = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(QUALIFICATION)


class MetaServerAuthorityQualificationTest(unittest.TestCase):
    def test_exact_report_only(self):
        selection = {"pangrova.meta.server.bin": "selected-server"}
        report = (
            '<testsuite name="Owner" tests="2" failures="0" errors="0" skipped="0">'
            '<properties><property name="pangrova.meta.server.bin" value="selected-server"/></properties>'
            '<testcase name="one" classname="Owner"/><testcase name="two" classname="Owner"/>'
            '</testsuite>'
        )
        QUALIFICATION.require_report(io.StringIO(report), "Owner", ("one", "two"), selection)
        for old, new in (
            ('name="two"', 'name="one"'),
            ('name="Owner"', 'name="Wrong"'),
            ('name="two" classname="Owner"/>', 'name="two" classname="Owner"><failure/></testcase>'),
            ('name="two" classname="Owner"/>', 'name="two" classname="Owner"><error/></testcase>'),
            ('</properties>', '<property name="pangrova.meta.server.bin" value="selected-server"/></properties>'),
            ('tests="2"',  'tests="1"'),
            ('skipped="0"', 'skipped="1"'),
            ('errors="0"', 'errors="1"'),
            ('failures="0"', 'failures="1"'),
            ('value="selected-server"', 'value="false"'),
            ('name="two" classname="Owner"/>', 'name="two" classname="Owner"><skipped/></testcase>'),
            ('name="two" classname="Owner"', 'name="two" classname="Other"'),
            ('<testcase name="two" classname="Owner"/>', ''),
        ):
            with self.subTest(old=old, new=new), self.assertRaises(ValueError):
                QUALIFICATION.require_report(io.StringIO(report.replace(old, new)), "Owner", ("one", "two"), selection)
        with self.assertRaises(FileNotFoundError):
            QUALIFICATION.require_report(SCRIPT.with_name("absent-metastore-report.xml"), "Owner", ("one", "two"), selection)


if __name__ == "__main__":
    unittest.main()
