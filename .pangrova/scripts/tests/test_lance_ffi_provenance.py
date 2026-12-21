from contextlib import redirect_stdout
import importlib.util
from io import StringIO
import json
import os
from pathlib import Path
import shutil
import stat
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[3] / "pangrova-worker-native/bin/lance-ffi-provenance.py"
SPEC = importlib.util.spec_from_file_location("lance_provenance", SCRIPT)
PROVENANCE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PROVENANCE)

HEADER = ("int32_t lance_ffi_abi_version(void);\n"
          "int32_t lance_ffi_last_error(void);\n")


FILESYSTEM_HEADER = "uint32_t pangrova_fs_abi_version(void);\n"


def nm_stub(directory, symbols):
    listing = "#!/bin/sh\n" + "".join(
        f"echo '0000000000000000 T {symbol}'\n" for symbol in symbols)
    for executable in ("llvm-nm", "nm"):
        path = Path(directory) / executable
        path.write_text(listing)
        path.chmod(path.stat().st_mode | stat.S_IEXEC | stat.S_IXGRP | stat.S_IXOTH)


class LanceArchiveProvenanceTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name) / "source"
        self.native = self.root / "pangrova-worker-native"
        self.crate = self.native / "lance-ffi"
        for name in ("Cargo.toml", "Cargo.lock", "build.rs", "rust-toolchain.toml",
                     ".cargo/config.toml", "src/lib.rs"):
            self.write(self.crate / name, name)
        self.transport = self.native / "filesystem-transport"
        self.write(self.transport / "Cargo.toml", "transport manifest")
        self.write(self.transport / "build.rs", "canonical transport protocol")
        self.write(self.transport / "src/lib.rs", "format-neutral transport")
        self.header = self.crate / "include/lance_c_ffi.h"
        self.write(self.header, HEADER)
        self.filesystem_header = self.header.with_name("pangrova_fs_ffi.h")
        self.write(self.filesystem_header, FILESYSTEM_HEADER)
        self.write(self.native / "bin/build-lance-ffi.sh", "build the official SDK")
        self.write(self.native / "bin/lance-ffi-provenance.py", "verify official inputs")
        self.protocol = self.root / "pangrova-protocol/src/main/proto/common.proto"
        self.write(self.protocol, "message TaskAttemptId {}")
        self.write(self.root / "pangrova-protocol/src/main/proto-imports/imported.proto", "import")
        descriptor_path = Path(".pangrova/scripts/proto-descriptors/canonical-v2.descriptor")
        self.descriptor = self.root / descriptor_path
        self.descriptor.parent.mkdir(parents=True)
        shutil.copyfile(SCRIPT.parents[2] / descriptor_path, self.descriptor)
        self.archive = Path(self.directory.name) / "liblance_c_ffi.a"
        self.write(self.archive, "compiled archive")
        self.capture = Path(self.directory.name) / "capture.json"
        self.capture.write_text(json.dumps(PROVENANCE.inputs(self.root)))
        self.tools = Path(self.directory.name) / "tools"
        self.tools.mkdir()
        self.compiler = self.tools / "rust host"
        (self.compiler / "bin").mkdir(parents=True)
        rustc = self.tools / "rustc"
        rustc.write_text(f"#!/bin/sh\necho '{self.compiler}/lib'\n")
        rustc.chmod(0o755)
        self.original_path = os.environ["PATH"]
        self.addCleanup(lambda: os.environ.__setitem__("PATH", self.original_path))

    @staticmethod
    def write(path, value):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(value)

    def use_symbols(self, symbols):
        nm_stub(self.compiler / "bin", [*symbols, "pangrova_fs_abi_version"])
        nm_stub(self.tools, [*symbols, "pangrova_fs_abi_version"])
        os.environ["PATH"] = f"{self.tools}{os.pathsep}{self.original_path}"

    def seal(self):
        PROVENANCE.seal(self.root, self.archive, self.header, "test-target", self.capture)

    def verify(self):
        PROVENANCE.verify(self.root, self.archive, self.header, "test-target")

    def test_requires_receipt_and_checks_actual_archive(self):
        self.use_symbols(["lance_ffi_abi_version", "lance_ffi_last_error"])
        with self.assertRaises(FileNotFoundError):
            self.verify()
        self.seal()
        self.verify()
        self.archive.write_text("different archive at the same path")
        with self.assertRaisesRegex(ValueError, "provenance differs"):
            self.verify()

    def test_production_link_note_is_bound_to_exact_archive(self):
        self.use_symbols(["lance_ffi_abi_version", "lance_ffi_last_error"])
        host = "x86_64-unknown-linux-gnu"
        build_log = self.archive.with_name("cargo.log")
        flags = "-lgcc_s -lutil -lrt -lpthread -lm -ldl -lc"
        self.write(build_log, f"note: native-static-libs: {flags}\n")
        PROVENANCE.seal(self.root, self.archive, self.header, host, self.capture, build_log)
        with redirect_stdout(StringIO()) as result:
            PROVENANCE.verify(self.root, self.archive, self.header, host, show_link_flags=True)
        self.assertEqual(flags, result.getvalue().strip())
        self.archive.write_text("different archive")
        with self.assertRaisesRegex(ValueError, "provenance differs"):
            PROVENANCE.verify(self.root, self.archive, self.header, host, show_link_flags=True)

    def test_link_note_rejects_missing_duplicate_and_cross_platform_evidence(self):
        build_log = self.archive.with_name("cargo.log")
        note = "note: native-static-libs: -lgcc_s -lutil\n"
        for malformed, platform in (("", "x86_64-unknown-linux-gnu"),
                (note + note, "x86_64-unknown-linux-gnu"),
                ("note: native-static-libs: -Wl,unexpected\n", "x86_64-unknown-linux-gnu"),
                (note, "aarch64-apple-darwin")):
            with self.subTest(malformed=malformed, platform=platform):
                self.write(build_log, malformed)
                with self.assertRaises(ValueError):
                    PROVENANCE.read_compiler_link_note(build_log, platform)

    def test_shared_native_filesystem_is_part_of_the_compiled_inputs(self):
        captured = PROVENANCE.inputs(self.root)
        transport = "pangrova-worker-native/filesystem-transport"
        self.assertEqual(captured[f"{transport}/Cargo.toml"],
                         PROVENANCE.digest(self.transport / "Cargo.toml"))
        self.assertEqual(captured[f"{transport}/build.rs"],
                         PROVENANCE.digest(self.transport / "build.rs"))
        self.assertEqual(captured[f"{transport}/src/lib.rs"],
                         PROVENANCE.digest(self.transport / "src/lib.rs"))

    def test_shared_filesystem_header_is_sealed_with_the_archive(self):
        self.use_symbols(["lance_ffi_abi_version", "lance_ffi_last_error"])
        self.seal()
        self.verify()
        self.filesystem_header.write_text(FILESYSTEM_HEADER + "int32_t pangrova_fs_more(void);\n")
        with self.assertRaisesRegex(ValueError, "provenance differs"):
            self.verify()

    def test_partial_inspection_rejects_even_a_complete_looking_listing(self):
        self.use_symbols(["lance_ffi_abi_version", "lance_ffi_last_error"])
        self.seal()
        with (self.compiler / "bin/llvm-nm").open("a") as stub:
            stub.write("exit 1\n")
        with self.assertRaisesRegex(ValueError, "Symbol inspection.*exit 1"):
            self.verify()
        receipt = Path(str(self.archive) + ".provenance.json")
        receipt.unlink()
        with self.assertRaisesRegex(ValueError, "Symbol inspection.*exit 1"):
            self.seal()
        self.assertFalse(receipt.exists())

    def test_compiler_inspector_precedes_an_incompatible_path_inspector(self):
        self.use_symbols(["lance_ffi_abi_version", "lance_ffi_last_error"])
        nm_stub(self.tools, [])
        self.seal()
        self.verify()

    def test_prebuilt_host_can_verify_but_cannot_seal(self):
        self.use_symbols(["lance_ffi_abi_version", "lance_ffi_last_error"])
        self.seal()
        (self.compiler / "bin/llvm-nm").unlink()
        self.verify()
        with self.assertRaisesRegex(ValueError, "llvm-tools-preview"):
            self.seal()

    def test_incomplete_abi_surface_is_rejected(self):
        self.use_symbols(["lance_ffi_abi_version"])
        with self.assertRaisesRegex(ValueError, "ABI is incomplete"):
            self.seal()

    def test_undeclared_export_is_rejected(self):
        self.use_symbols(["lance_ffi_abi_version", "lance_ffi_last_error", "lance_ffi_extra"])
        with self.assertRaisesRegex(ValueError, "Unexpected official Lance C symbols"):
            self.seal()

    def test_rejects_protocol_change_and_addition_after_build(self):
        self.use_symbols(["lance_ffi_abi_version", "lance_ffi_last_error"])
        self.seal()
        original = self.protocol.read_text()
        self.protocol.write_text("message TaskAttemptId { string worker_identity = 10; }")
        with self.assertRaises(ValueError):
            self.verify()
        self.protocol.write_text(original)
        self.write(self.protocol.parent / "new.proto", "new protocol input")
        with self.assertRaises(ValueError):
            self.verify()

    def test_refuses_to_seal_when_sources_changed_during_cargo(self):
        self.use_symbols(["lance_ffi_abi_version", "lance_ffi_last_error"])
        self.write(self.crate / "src/lib.rs", "changed during compilation")
        with self.assertRaisesRegex(ValueError, "changed during compilation"):
            self.seal()
        self.assertFalse(Path(str(self.archive) + ".provenance.json").exists())

    def test_changed_codegen_descriptor_prevents_sealing(self):
        self.use_symbols(["lance_ffi_abi_version", "lance_ffi_last_error"])
        self.descriptor.write_bytes(self.descriptor.read_bytes()[:-1])
        with self.assertRaisesRegex(ValueError, "changed during compilation"):
            self.seal()
        self.assertFalse(Path(str(self.archive) + ".provenance.json").exists())

    def test_installed_archive_tracks_actual_codegen_descriptor(self):
        self.use_symbols(["lance_ffi_abi_version", "lance_ffi_last_error"])
        self.seal()
        self.verify()
        self.descriptor.write_bytes(self.descriptor.read_bytes()[:-1])
        with self.assertRaisesRegex(ValueError, "provenance differs"):
            self.verify()

    def test_header_source_is_part_of_the_native_archive_receipt(self):
        self.use_symbols(["lance_ffi_abi_version", "lance_ffi_last_error"])
        self.seal()
        self.write(self.header, HEADER + "int32_t lance_ffi_added(void);\n")
        with self.assertRaisesRegex(ValueError, "provenance differs"):
            self.verify()

    def test_packaged_receipt_is_relocatable_but_header_and_target_are_fenced(self):
        self.use_symbols(["lance_ffi_abi_version", "lance_ffi_last_error"])
        self.seal()
        relocated = Path(self.directory.name) / "relocated"
        shutil.copytree(self.root, relocated)
        installed_header = Path(self.directory.name) / "installed/include/lance_c_ffi.h"
        installed_header.parent.mkdir(parents=True)
        shutil.copy2(self.header, installed_header)
        shutil.copy2(self.filesystem_header, installed_header.with_name(self.filesystem_header.name))
        PROVENANCE.verify(relocated, self.archive, installed_header, "test-target")
        with self.assertRaises(ValueError):
            PROVENANCE.verify(relocated, self.archive, installed_header, "other-target")
        installed_header.write_text("different header")
        with self.assertRaises(ValueError):
            PROVENANCE.verify(relocated, self.archive, installed_header, "test-target")


if __name__ == "__main__":
    unittest.main()
