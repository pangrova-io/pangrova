"""A Java native declaration without a Native definition is a one-sided contract."""
import importlib.util
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / ".pangrova/scripts/check-jni-declaration-symmetry.py"

spec = importlib.util.spec_from_file_location("jni_declaration_symmetry", SCRIPT)
symmetry = importlib.util.module_from_spec(spec)
spec.loader.exec_module(symmetry)

JAVA = """package org.pangrova.worker.demo;

public final class Demo {
    // native pool( is prose, not a declaration
    private static final String NOTE = "native configuration(";

    public static native long openHandle(String uri);

    private native void closeHandle(long handle);
}
"""


def declarations_in(source):
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "Demo.java"
        path.write_text(source, encoding="utf-8")
        return symmetry.java_declarations(path)


class JniDeclarationSymmetryTest(unittest.TestCase):
    def test_repository_is_symmetric(self):
        declarations = symmetry.repository_declarations()
        self.assertTrue(declarations)
        self.assertEqual([], symmetry.evaluate(declarations, symmetry.repository_symbols()))

    def test_prose_and_strings_are_not_declarations(self):
        self.assertEqual(["openHandle", "closeHandle"],
                         [method for _, _, method in declarations_in(JAVA)])

    def test_declaration_without_definition_fails(self):
        errors = symmetry.evaluate(
            declarations_in(JAVA),
            {"Java_org_pangrova_worker_demo_Demo_openHandle"})
        self.assertEqual(
            ["Demo.closeHandle is declared native but no Native definition exports "
             "Java_org_pangrova_worker_demo_Demo_closeHandle"], errors)

    def test_overloaded_definition_satisfies_a_declaration(self):
        self.assertEqual([], symmetry.evaluate(
            declarations_in(JAVA),
            {"Java_org_pangrova_worker_demo_Demo_openHandle",
             "Java_org_pangrova_worker_demo_Demo_closeHandle__J"}))

    def test_nested_class_definition_satisfies_a_declaration(self):
        self.assertEqual([], symmetry.evaluate(
            [("org_pangrova_worker_demo", "Demo", "openHandle")],
            {"Java_org_pangrova_worker_demo_Demo_Inner_openHandle"}))


if __name__ == "__main__":
    unittest.main()
