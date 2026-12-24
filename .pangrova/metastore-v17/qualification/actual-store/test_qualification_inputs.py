"""Executable exact-scope and mandatory actual runtime evidence checks."""
import importlib.util
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest

HERE=Path(__file__).resolve().parent
spec=importlib.util.spec_from_file_location("lock_subset",HERE/"verify-r0-lock-subset.py")
lock_subset=importlib.util.module_from_spec(spec)
spec.loader.exec_module(lock_subset)
MANDATORY=(
    "group::tests::independent_group_open_reopen_identity_and_no_fallback",
    "group::tests::sync_atomic_cas_snapshot_and_failed_prefix",
    "group::tests::one_log_owner_and_shared_quarantine",
    "group::tests::poisoned_writer_cannot_return_a_read_or_acknowledgment",
    "group::tests::corrupt_or_missing_initial_wal_rejects_reopen_after_process_crash",
    "group::tests::ordered_log_pages_exact_snapshot_and_atomic_half_open_tombstone",
    "group::tests::state_auxiliary_scans_share_exact_snapshot_and_bounds",
    "batch::tests::actual_log_entry_bound_fits_native_page_and_anchor_capacity",
    "qualification::concrete::actual_concrete_native_log_durable_stream_and_max",
    "qualification::concrete::actual_concrete_native_membership_command_bytes_and_feature_fence",
    "actual_typed_entry_roundtrip_key_and_feature_fences",
    "library_advanced_log_vote_lossless",
)

def verify_test_log(text):
    # Concrete test names may be nested in the actual crate path, but
    # every exact suffix must be present once and only once as successful.
    lines=text.splitlines()
    for name in MANDATORY:
        pattern=re.compile(r"^test (?:[A-Za-z_][A-Za-z0-9_]*::)*"+re.escape(name)+r" \.\.\. (.+)$")
        observed=[m.group(1) for line in lines if (m:=pattern.fullmatch(line))]
        if observed!=["ok"]:
            raise ValueError(f"actual mandatory test {name}: observed {observed!r}")
    summaries=[line for line in lines if line.startswith("test result:")]
    if not summaries:
        raise ValueError("missing actual Cargo test summaries")
    for line in summaries:
        if not re.fullmatch(r"test result: ok\. \d+ passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in .+",line):
            raise ValueError("unqualified test summary: "+line)
    print(f"actual named native/typed qualification tests: {len(MANDATORY)}/{len(MANDATORY)}")

class QualificationInputs(unittest.TestCase):
    def test_exact_subset(self):
        lock_subset.verify_subset({("a","1"):"x",("b","2"):"y"},{("a","1"):"x"})
        for bad in ({("a","1"):"changed"},{("a","2"):"x"}):
            with self.assertRaises(ValueError):
                lock_subset.verify_subset({("a","1"):"x"},bad)
    def test_actual_named_results(self):
        good="\n".join(f"test actual::{name} ... ok" for name in MANDATORY)
        summary="\ntest result: ok. 12 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1s"
        verify_test_log(good+summary)
        for bad in (good.replace(MANDATORY[0], "unrelated"),
                    good.replace("... ok","... ignored",1),
                    good+"\n"+good.splitlines()[0],
                    good+summary.replace("0 ignored","1 ignored")):
            with self.assertRaises(ValueError):
                verify_test_log(bad+summary)
    def test_select_exact_inputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            def git(*args):
                return subprocess.check_output(["git","-C",tmp,*args],text=True).strip()
            git("init","-q");git("config","user.name","fixture");git("config","user.email","fixture@example.invalid")
            def commit(name):
                p=root/name;p.parent.mkdir(parents=True,exist_ok=True);p.write_text(name+"\n")
                git("add",name);git("commit","-qm",name);return git("rev-parse","HEAD")
            old=commit("unrelated/a")
            new=commit("unrelated/b")
            def select(before,expected,action="synchronize",event="pull_request"):
                output=root/"outputs";output.write_text("")
                env=dict(os.environ,EXPECTED_SHA=expected,EVENT_NAME=event,EVENT_ACTION=action,
                         BEFORE_SHA=before,GITHUB_OUTPUT=str(output))
                result=subprocess.run(["bash",str(HERE/"select-s08-scope.sh")],cwd=tmp,env=env,
                                     text=True,capture_output=True)
                return result.returncode,output.read_text()
            self.assertEqual(select(old,new),(0,f"tested-sha={new}\nselected=false\n"))
            scoped=commit("pangrova-metastore/pangrova-metastore-server/crates/meta-storage/src/group.rs")
            self.assertEqual(select(new,scoped),(0,f"tested-sha={scoped}\nselected=true\n"))
            self.assertNotEqual(select(new,old)[0],0)
            self.assertNotEqual(select("0"*40,scoped)[0],0)
            self.assertEqual(select("",scoped,"","workflow_dispatch"),(0,f"tested-sha={scoped}\nselected=true\n"))

if __name__=="__main__":
    if len(sys.argv)==2:
        verify_test_log(Path(sys.argv[1]).read_text())
    else:
        unittest.main()
