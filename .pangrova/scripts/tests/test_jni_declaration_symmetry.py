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
BASE = "Java_org_pangrova_worker_demo_Demo_"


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

    def test_repository_header_alone_does_not_satisfy_declarations(self):
        header = ROOT / "pangrova-worker-native/src/jni/JniEntryPoints.h"
        symbols = symmetry.native_symbols([header.read_text(encoding="utf-8")])
        self.assertEqual(set(), symbols)
        declarations = symmetry.repository_declarations()
        self.assertEqual(len(declarations), len(symmetry.evaluate(declarations, symbols)))

    def test_prose_and_strings_are_not_declarations(self):
        declarations = declarations_in(JAVA)
        self.assertEqual(["openHandle", "closeHandle"], [item[2] for item in declarations])

    def test_packaged_abi_covers_internal_owners_without_opening_overloads(self):
        declarations = declarations_in(JAVA.replace("public final class", "final class"))
        self.assertEqual([BASE + "closeHandle", BASE + "openHandle"],
                         symmetry.packaged_short_symbols(declarations))
        overloaded = [*declarations, (*declarations[1][:3], "I")]
        with self.assertRaisesRegex(ValueError, "overloaded JNI method requires javac -h"):
            symmetry.packaged_short_symbols(overloaded)

    def test_declaration_without_definition_fails(self):
        errors = symmetry.evaluate(declarations_in(JAVA), {BASE + "openHandle"})
        self.assertEqual(
            ["Demo.closeHandle is declared native but no Native definition exports "
             + BASE + "closeHandle"], errors)

    def test_signature_qualified_definition_satisfies_a_declaration(self):
        self.assertEqual([], symmetry.evaluate(
            declarations_in(JAVA), {BASE + "openHandle", BASE + "closeHandle__J"}))

    def test_wrong_signature_does_not_satisfy_a_declaration(self):
        self.assertEqual(1, len(symmetry.evaluate(
            declarations_in(JAVA), {BASE + "openHandle", BASE + "closeHandle__I"})))

    def test_unrelated_class_does_not_satisfy_outer_declaration(self):
        for cls in ("Other", "Demo_Inner", "Demo_00024Inner"):
            with self.subTest(cls=cls):
                self.assertEqual(2, len(symmetry.evaluate(
                    declarations_in(JAVA),
                    {f"Java_org_pangrova_worker_demo_{cls}_openHandle",
                     f"Java_org_pangrova_worker_demo_{cls}_closeHandle__J"})))

    def test_nested_classes_use_their_actual_binary_names(self):
        declarations = declarations_in("""package demo;
            class Demo {
                char brace = '}';
                static class Inner {
                    native void open();
                    static class Deep { native void close(); }
                }
                native void open();
            }
            class Other { native void open(); }
        """)
        self.assertEqual(["Demo$Inner", "Demo$Inner$Deep", "Demo", "Other"],
                         [item[1] for item in declarations])
        self.assertEqual([], symmetry.evaluate(declarations, {
            "Java_demo_Demo_00024Inner_open", "Java_demo_Demo_00024Inner_00024Deep_close",
            "Java_demo_Demo_open", "Java_demo_Other_open"}))
        self.assertEqual(3, len(symmetry.evaluate(
            declarations, {"Java_demo_Demo_00024Inner_open"})))

    def test_default_package_underscores_and_unicode_are_mangled(self):
        declarations = declarations_in("class Demo_é { native void open_handle(); }")
        self.assertEqual([], symmetry.evaluate(
            declarations, {"Java_Demo_1_000e9_open_1handle"}))
        self.assertTrue(symmetry.evaluate(declarations, {"Java_Demo_é_open_handle"}))

    def test_overloads_require_each_exact_signature(self):
        declarations = declarations_in("""package org.pangrova.worker.demo;
            class Demo {
                native void closeHandle(long handle);
                native void closeHandle(int handle);
            }
        """)
        for symbols, missing in (({BASE + "closeHandle__J"}, 1),
                                 ({BASE + "closeHandle__D"}, 2),
                                 ({BASE + "closeHandle"}, 2)):
            with self.subTest(symbols=symbols):
                self.assertEqual(missing, len(symmetry.evaluate(declarations, symbols)))
        self.assertEqual([], symmetry.evaluate(
            declarations, {BASE + "closeHandle__J", BASE + "closeHandle__I"}))

    def test_reference_array_and_empty_signatures(self):
        declarations = declarations_in("""package demo;
            import java.nio.ByteBuffer;
            class Demo {
                native void open();
                native void open(String[] names, final ByteBuffer buffer, long... ids);
                static class Inner {}
                native void open(Inner value);
            }
        """)
        self.assertEqual([], symmetry.evaluate(declarations, {
            "Java_demo_Demo_open__",
            "Java_demo_Demo_open___3Ljava_lang_String_2Ljava_nio_ByteBuffer_2_3J",
            "Java_demo_Demo_open__Ldemo_Demo_00024Inner_2"}))

    def test_prototypes_references_and_calls_are_not_definitions(self):
        for source in (
                f"JNIEXPORT void JNICALL {BASE}openHandle(JNIEnv*, jclass);",
                f"JNIEXPORT void JNICALL {BASE}openHandle(JNIEnv*, jclass);\nvoid other() {{}}",
                f"auto pointer = &{BASE}openHandle;",
                f"void caller() {{ {BASE}openHandle(env, clazz); }}",
                f"if ({BASE}openHandle(env, clazz)) {{ work(); }}"):
            with self.subTest(source=source):
                self.assertEqual(set(), symmetry.native_symbols([source]))

    def test_comments_and_literals_are_not_definitions(self):
        definition = f"void {BASE}openHandle(JNIEnv*, jclass) {{}}"
        for source in (
                f"// {definition}\n",
                f"/* {definition} */",
                f'const char* text = "{definition}";',
                f"int text = '{definition}';",
                f'const char* text = R"({definition})";',
                f'const char* text = u8R"tag(\" // /* \'\n{definition}\n)tag";',
                f'const char* text = LR"tag()other\" {definition})tag";',
                f'const char* text = "escaped \\\" // {definition}";',
                "// continued comment \\\n" + definition):
            with self.subTest(source=source):
                self.assertEqual(set(), symmetry.native_symbols([source]))

    def test_unterminated_noise_cannot_supply_definitions(self):
        definition = f"void {BASE}openHandle(JNIEnv*, jclass) {{}}"
        for prefix in ("/*", '"', "'", 'R"tag('):
            with self.subTest(prefix=prefix):
                self.assertEqual(set(), symmetry.native_symbols([prefix + definition]))

    def test_multiline_definitions_survive_adjacent_noise(self):
        source = r'''
            const char* url = "https://example.invalid/*not a comment*/";
            const char* raw = R"tag(" // ' /* )tag";
            char quote = '\'';
            char wide = L'"';
            auto count = 1'000'000;
            extern "C" {
                JNIEXPORT jlong JNICALL
                Java_org_pangrova_worker_demo_Demo_openHandle(
                    JNIEnv* env, /* ) ; { */ jclass clazz,
                    jstring uri
                ) /* definition, not a prototype */
                {
                    return 0;
                }
                JNIEXPORT void JNICALL
                Java_org_pangrova_worker_demo_Demo_closeHandle__J(
                    JNIEnv* env, jclass clazz, jlong handle) {}
            }
        '''
        symbols = symmetry.native_symbols([source])
        self.assertEqual({BASE + "openHandle", BASE + "closeHandle__J"}, symbols)
        self.assertEqual([], symmetry.evaluate(declarations_in(JAVA), symbols))

    def test_definition_parameters_are_balanced(self):
        source = f"void {BASE}openHandle(JNIEnv*, void (*callback)(int)) {{}}"
        self.assertEqual({BASE + "openHandle"}, symmetry.native_symbols([source]))


if __name__ == "__main__":
    unittest.main()
