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
    "group::tests::typed_placement_binding_rechecks_actual_reserved_identity",
    "group::tests::same_group_snapshot_directory_reopens_and_never_repairs_missing",
    "group::tests::read_view_quiescence_waits_until_actual_snapshot_drop",
    "identity::tests::snapshot_child_is_private_exclusive_and_never_repaired_on_open",
    "batch::tests::state_adapter_worst_case_physical_coverage_is_exact",
    "state_machine::native_qualification::original_quality_parent_unique_rejects_invalid_snapshot_before_selector",
    "state_machine::native_qualification::reopen_missing_reverse_owner_index_refuses_before_serving",
    "state_machine::native_qualification::actual_stream_gap_never_skips_committed_effect",
    "state_machine::native_qualification::retired_generation_waits_for_actual_old_pinned_view",
    "state_machine::native_qualification::exact_snapshot_install_replay_does_not_allocate_next_generation",
    "state_machine::native_qualification::mismatched_scope_receipt_occupancy_refuses_snapshot_without_selector_change",
    "state_machine::native_qualification::unobserved_committed_receipt_reopens_and_exact_replay_does_not_extend",
    "renewal_case::tests::actual_canonical_seed_and_independent_application_workload_oracle",
    "official_suite::concrete::actual_official_openraft_application_suite",
)
OFFICIAL_STORAGE="official_suite::concrete::actual_unmodified_official_openraft_storage_suite"

def verify_test_log(text):
    lines=text.splitlines()
    def observations(name):
        pattern=re.compile(r"^test (?:[A-Za-z_][A-Za-z0-9_]*::)*"+re.escape(name)+r" \.\.\. (.+)$")
        return [m.group(1) for line in lines if (m:=pattern.fullmatch(line))]
    problems=[]
    passed=0
    for name in MANDATORY:
        observed=observations(name)
        if observed==["ok"]:
            passed+=1
        else:
            problems.append(f"actual mandatory test {name}: observed {observed!r}")
    print(f"actual named directed/native/application qualification tests: {passed}/{len(MANDATORY)}")
    # Report the unmodified upstream result separately. Its known sparse
    # recovery-fixture semantics may conflict with strict production apply;
    # actual failure remains visible and fails the whole qualification.
    official=observations(OFFICIAL_STORAGE)
    print(f"unmodified official OpenRaft Storage Suite: {official!r}")
    if official!=["ok"]:
        problems.append(f"unmodified official Storage Suite not qualified: {official!r}")
    summaries=[line for line in lines if line.startswith("test result:")]
    if not summaries:
        problems.append("missing actual Cargo test summaries")
    for line in summaries:
        if not re.fullmatch(r"test result: ok\. \d+ passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in .+",line):
            problems.append("unqualified test summary: "+line)
    if problems:
        raise ValueError("; ".join(problems))

class QualificationInputs(unittest.TestCase):
    def test_exact_subset(self):
        lock_subset.verify_subset({("a","1"):"x",("b","2"):"y"},{("a","1"):"x"})
        for bad in ({("a","1"):"changed"},{("a","2"):"x"}):
            with self.assertRaises(ValueError):
                lock_subset.verify_subset({("a","1"):"x"},bad)
    def test_actual_named_results(self):
        good="\n".join(f"test actual::{name} ... ok" for name in (*MANDATORY,OFFICIAL_STORAGE))
        summary=f"\ntest result: ok. {len(MANDATORY)+1} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1s"
        verify_test_log(good+summary)
        for bad in (good.replace(MANDATORY[0], "unrelated"),
                    good.replace("... ok","... ignored",1),
                    good+"\n"+good.splitlines()[0],
                    good+summary.replace("0 ignored","1 ignored"),
                    good.replace(OFFICIAL_STORAGE+" ... ok",OFFICIAL_STORAGE+" ... FAILED")):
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
