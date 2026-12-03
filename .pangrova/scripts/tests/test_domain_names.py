import importlib.util
import subprocess
import tempfile
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location('domain_names', Path(__file__).resolve().parents[1] / 'check_domain_names.py')
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)


class DomainNamesTest(unittest.TestCase):
    def findings(self, path, source):
        return list(gate.violations(Path(path), source))

    def test_unstaged_rename_checks_new_source_and_skips_removed_file(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            subprocess.run(['git', 'init', '-q', directory], check=True)
            old = root / 'OldBinding.java'
            old.write_text('class OldBinding {}', encoding='utf-8')
            subprocess.run(['git', 'add', 'OldBinding.java'], cwd=root, check=True)
            old.unlink()
            (root / 'NewBinding.java').write_text('class NewBinding {}', encoding='utf-8')
            self.assertEqual(gate.source_paths(root), [Path('NewBinding.java')])
            self.assertTrue(self.findings('NewBinding.java', 'class NewBinding {}'))

    def test_files_and_nested_types_include_test_wrappers_and_misspelling(self):
        self.assertEqual(len(self.findings('src/AccessBinding.h', '#pragma once')), 1)
        self.assertEqual(len(self.findings('src/AccessBindings.h', '#pragma once')), 1)
        for name in ('ReadBinding', 'Wiring', 'StorageWireing', 'StorageBindingIntegrationTest',
                     'ReadBindings', 'Wirings', 'StorageWireings', 'StorageBindingsIntegrationTest'):
            with self.subTest(name=name):
                self.assertEqual(len(self.findings('Outer.java', f'class Outer {{ record {name}() {{}} }}')), 1)

    def test_comments_literals_and_using_external_types_are_not_declarations(self):
        self.assertFalse(self.findings('Types.cpp', """
            // class ExampleBinding
            /* struct ExternalWiring */
            using vendor::CallBinding;
            auto s = R"sql(quoted "class OutsideBinding")sql";
            void use(vendor::CallBinding value);
        """))
        self.assertFalse(self.findings('Source.java', 'class Source { String x = "record FooBinding"; }'))
        self.assertFalse(self.findings('source.py', 'doc = "class FooBinding"'))

    def test_aliases_python_and_rust_are_covered(self):
        for path, text in [('source.cpp', 'using ReadBinding = Plan;'),
                           ('source.cpp', 'using ReadBindings = Plan;'),
                           ('source.h', 'typedef unsigned long ReadBinding;'),
                           ('source.rs', 'pub struct ReadBinding { rows: u64 }'),
                           ('source.py', 'class ReadBinding:\n    pass')]:
            with self.subTest(path=path):
                self.assertEqual(len(self.findings(path, text)), 1)

    def test_wire_exception_cannot_grandfather_a_different_name_or_path(self):
        self.assertFalse(self.findings(gate.EXECUTION, 'message OperatorBinding {}'))
        self.assertEqual(len(self.findings(gate.EXECUTION, 'message OtherBinding {}')), 1)
        self.assertEqual(len(self.findings('new.proto', 'message OperatorBinding {}')), 1)
