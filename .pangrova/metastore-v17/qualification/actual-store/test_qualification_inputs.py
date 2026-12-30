"""Executable exact-scope and mandatory actual runtime evidence checks."""
import importlib.util
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import tomllib
import unittest

HERE=Path(__file__).resolve().parent
spec=importlib.util.spec_from_file_location("lock_subset",HERE/"verify-r0-lock-subset.py")
lock_subset=importlib.util.module_from_spec(spec)
spec.loader.exec_module(lock_subset)
spec=importlib.util.spec_from_file_location("provenance", HERE/"verify-build-provenance.py")
provenance=importlib.util.module_from_spec(spec)
spec.loader.exec_module(provenance)
MANDATORY=(
    "group::tests::independent_group_open_reopen_identity_and_no_fallback",
    "group::tests::sync_atomic_cas_snapshot_and_failed_prefix",
    "group::tests::one_log_owner_and_shared_quarantine",
    "group::tests::poisoned_writer_cannot_return_a_read_or_acknowledgment",
    "group::tests::corrupt_or_missing_initial_wal_rejects_reopen_after_process_crash",
    "group::tests::ordered_log_pages_exact_snapshot_and_atomic_half_open_tombstone",
    "group::tests::state_auxiliary_scans_share_exact_snapshot_and_bounds",
    "batch::tests::actual_log_entry_bound_fits_native_page_and_anchor_capacity",
    "log_store::tests::log::concrete::actual_concrete_native_log_durable_stream_and_max",
    "log_store::tests::log::concrete::actual_concrete_native_membership_command_bytes_and_feature_fence",
    "codec::actual_typed_entry_roundtrip_key_and_feature_fences",
    "codec::library_advanced_log_vote_lossless",
    "group::tests::typed_placement_binding_rechecks_actual_reserved_identity",
    "group::tests::same_group_snapshot_directory_reopens_and_never_repairs_missing",
    "group::tests::read_view_quiescence_waits_until_actual_snapshot_drop",
    "identity::tests::snapshot_child_is_private_exclusive_and_never_repaired_on_open",
    "batch::tests::state_adapter_worst_case_physical_coverage_is_exact",
    "replica::snapshot::tests::original_quality_parent_unique_rejects_invalid_snapshot_before_selector",
    "replica::snapshot::tests::reopen_missing_reverse_owner_index_refuses_before_serving",
    "replica::snapshot::tests::actual_stream_gap_never_skips_committed_effect",
    "replica::snapshot::tests::retired_generation_waits_for_actual_old_pinned_view",
    "replica::snapshot::tests::exact_snapshot_install_replay_does_not_allocate_next_generation",
    "replica::snapshot::tests::mismatched_scope_receipt_occupancy_refuses_snapshot_without_selector_change",
    "replica::snapshot::tests::unobserved_committed_receipt_reopens_and_exact_replay_does_not_extend",
    "log_store::tests::renewal::tests::actual_canonical_seed_and_independent_application_workload_oracle",
    "log_store::tests::suite::concrete::actual_official_openraft_application_suite",
    "log_store::order::tests::actual_advanced_leader_order_preserves_valid_and_rejects_descending",
    "log_store::tests::log::concrete::actual_concrete_native_advanced_log_order_rejects_descending_append",
    "log_store::tests::log::concrete::actual_concrete_native_advanced_log_order_quarantines_descending_reopen",
    "log_store::tests::suite::fixture::actual_explicit_fixture_openraft_storage_suite_all_47",
    "log_store::tests::suite::generic_contract::actual_direct_generic_openraft_storage_contract_27",
    "replica::read::tests::actual_three_replica_readindex_same_state_and_partition",
    "replica::read::deadline::tests::actual_late_ready_and_clock_regression_rejected",
    "replica::worker::tests::actual_worker_lifecycle_common_receipt_conflicts_snapshot_reopen",
    "replica::worker::tests::actual_worker_shared_receipt_full_preserves_current_lease_across_reopen",
    "group::tests::actual_pre_wal_admission_rechecks_after_lock_and_cas_without_mutation",
    "snapshot::tests::exclusive_stage_and_exact_selected_artifact",
    "snapshot::tests::concurrent_live_stage_budget_gc_and_interrupted_reopen",
    "snapshot::tests::sealed_abandoned_snapshot_needs_selected_aware_collection",
    "snapshot::tests::actual_process_interrupted_stage_reopen",
    "log_store::tests::suite::concrete::actual_pre_raft_startup_cross_owner_and_recovery_relation",
    "log_store::tests::suite::concrete::actual_live_horizon_rejects_all_durable_write_boundaries",
    "log_store::tests::suite::concrete::actual_streamed_snapshot_exact_bytes_and_original_local_selection",
    "peer::tests::actual_peer_frame_bound_identity_and_original_response_variants",
    "replica::archive::tests::actual_archive_control_root_cas_and_hot_miss_fail_closed",
    "replica::worker::tests::watch::actual_watch_complete_list_dense_pages_and_compaction_resync",
    "replica::worker::tests::watch::actual_watch_replay_and_receipt_full_only_advance_applied_progress",
    "replica::worker::tests::read::actual_worker_fixed_revision_list_does_not_mix_later_registry_write",
    "replica::worker::tests::read::actual_worker_point_and_list_never_translate_missing_lease_into_absence",
    "replica::worker::tests::read::actual_worker_future_registration_is_never_ready_in_a_pinned_read",
    "config::input::tests::actual_exact_operator_json_and_strict_rejections",
    "config::input::tests::actual_local_file_bound_permissions_and_symlink",
    "config::tests::actual_host_config_validates_group_roster_limits_without_creating_storage",
    "root::bootstrap::tests::actual_canonical_root_bootstrap_binds_full_genesis",
    "root::bootstrap::tests::signature::actual_signed_root_bootstrap_nonzero_initializer_and_rejections",
    "root::genesis::tests::signed_root_body_and_pending_commitment_are_exact",
    "root::actor::tests::root_actor_change_scope_digest_and_receipt_are_single_contract",
    "log_store::retention::tests::exact_hard_cap_and_reserved_half",
    "log_store::tests::log::concrete::actual_unreleased_root_hard_log_caps_and_exact_reopen",
    "replica::authority::selection::tests::final_actor_expiry_never_publishes_live_or_known_absence",
    "replica::archive::tests::actual_archive_higher_fence_rebind_holds_unknown_until_exact_ack",
    "replica::archive::tests::scope::actual_colocated_root_admin_issue_grant_and_revoke_prior_authority",
    "snapshot::tests::durable_active_capture_and_selected_snapshot_both_survive_gc_and_reopen",
    "replica::root::recovery::tests::root_backup_reader_exact_cumulative_bound_and_no_extra_seek",
    "replica::root::recovery::tests::actual_root_backup_selected_original_role_grants_and_one_shot_stage",
    "replica::read::deadline::tests::actual_recovery_bound_never_resets_or_widens_ordinary",
    "replica::root::recovery::tests::actual_root_backup_three_physical_voters_and_exact_log_prefix",
    "replica::root::recovery::tests::actual_invalidated_recovery_floor_reopens_prior_purged_prefix_without_new_purge",
    "replica::execution::tests::actual_root_and_ordinary_global_tokens_and_authenticated_bulk_renewal",
    "replica::worker::tests::watch::actual_root_revocation_fences_worker_transport_without_retiring_lease",
    "qualification::cluster::actual_signed_three_root_voters_ready_restart_before_release",
    "transport::listener::tests::actual_socket_capacity_before_tls_decode",
    "registry::worker::transport::tests::original_generated_server_rejects_large_ordinary_before_handler",
    "registry::coordinator::baseline::capture_memory_tests::aggregate_catalog_memory_precharges_bounded_retained_and_transient",
    "registry::coordinator::baseline::capture_memory_tests::cancellation_does_not_release_actual_blocking_capture_capacity",
    "peer::directory::tests::actual_remote_directory_reply_full_identity_and_monotonic_cut",
    "execution::codec::bulk_wire_tests::original_canonical_bulk_always_has_bounded_real_mutate_and_resolve_reply",
    "source::transport::tests::source_self_actor_ordinary_limit_precedes_generated_handler",
    "log_store::retention::qualification::actual_released_root_log_ceiling_and_legacy_overcap_reopen",
    "backup::spool::tests::captured_witness_spool_exact_order_sha_quota_and_cleanup",
    "backup::spool::tests::captured_path_prefix_keeps_original_bytes_and_quota_without_copy",
    "backup::spool::tests::expired_path_reader_stops_without_releasing_live_resource",
    "replica::root::recovery::tests::actual_source_pending_one_renew_reserved_and_unknown_never_replayed",
    "replica::root::recovery::tests::actual_prior_floor_cold_restart_near_expiry_preserves_original_horizon",
    "log_store::retention::tests::coverage_complete_window_and_exact_intermediate_gate",
    "receipt::archive::index::tests::durable_coverage_one_page_cas_resume_and_exact_retention_renewal",
    "receipt::archive::index::tests::exact_version_retention_extension_never_reissues_unknown_and_reconciles_observed_state",
    "replica::root::maintenance::renewal_tests::original_root_renewal_refuses_nonempty_local_shortcut",
    "replica::read::deadline::tests::configured_recovery_maintenance_window_preserves_full_next_operation",
    "replica::root::recovery::tests::actual_new_floor_reservation_rejects_short_current_owner_with_long_pending_grants",
    "backup::provider::protection::tests::original_bucket_default_protection_must_cover_exact_new_backup_horizon",
    "backup::supervisor::admission::continuity_tests::actual_local_recovery_workflow_overlap_and_cancellation_release_admission",
    "operator::emergency::tests::exact_operator_timeout_bound",
    "log_store::startup::tests::exact_startup_vote_covers_prior_committed_leader",
    "object::transfer::tests::each_phase_has_exact_cuts_and_strict_actual_order",
    "object::transfer::tests::later_revocation_preserves_only_historical_evidence",
    "journal::acceptance::tests::accepted_primary_index_and_session_assignment_are_exact",
    "journal::acceptance::tests::exact_initial_pair_reserves_mandatory_terminal_growth_before_admission",
    "journal::acceptance::tests::one_original_journal_reservation_custody_verify_accept_and_terminal_chain",
    "journal::acceptance::tests::terminal_receipt_retains_original_key_but_never_admits_new_assignment",
    "journal::acceptance::tests::terminal_start_cannot_precede_initial_acceptance_commit_even_with_later_terminal_commit",
    "journal::command::tests::actual_ten_original_action_cross_language_golden",
    "source::qualification::tests::signed_original_journal_provider_never_crosses_roles_or_namespace",
    "state::tests::journal_enabled_execution_budget_requires_exact_snapshot_feature",
    "state::tests::mandatory_journal_receipts_survive_exact_ordinary_capacity",
    "replica::execution::tests::actual_original_query_journal_custody_set_and_terminal_shared_receipt_reserve",
    "query::journal::tests::journal_exact_method_limits_precede_generated_handler",
    "query::journal::tests::journal_claim_seal_cannot_transfer_provider_domain_cut_or_process",
)
OFFICIAL_STORAGE="log_store::tests::suite::concrete::actual_unmodified_official_openraft_storage_suite"

# Separate stock-compatible direct methods; never replace raw/explicit 47.
DIRECT_GENERIC_CASES=(
    "last_membership_in_log_initial",
    "last_membership_in_log_multi_step",
    "get_membership_initial",
    "get_membership_from_log_and_empty_sm",
    "get_initial_state_without_init",
    "save_vote",
    "get_log_entries",
    "limited_get_log_entries",
    "leader_bounded_stream",
    "entries_stream",
    "try_get_log_entry",
    "log_reader_reads_new_entries",
    "initial_logs",
    "get_log_state",
    "get_log_id",
    "purge_logs_upto_0",
    "purge_logs_upto_5",
    "purge_logs_upto_20",
    "delete_logs_after_11",
    "delete_logs_after_5",
    "delete_logs_after_0",
    "delete_logs_after_none",
    "append_to_log",
    "snapshot_meta",
    "snapshot_meta_optional",
    "apply_single",
    "apply_multiple",
)

EXPLICIT_FIXTURE_CASES=(
    ('last_membership_in_log_initial',0),
    ('last_membership_in_log',1),
    ('last_membership_in_log_multi_step',0),
    ('get_membership_initial',0),
    ('get_membership_from_log_and_empty_sm',0),
    ('get_membership_from_empty_log_and_sm',1),
    ('get_membership_from_log_le_sm_last_applied',1),
    ('get_membership_from_log_gt_sm_last_applied_1',1),
    ('get_membership_from_log_gt_sm_last_applied_2',1),
    ('get_initial_state_without_init',0),
    ('get_initial_state_membership_from_empty_log_and_sm',1),
    ('get_initial_state_membership_from_sm_inlog_is_smaller',1),
    ('get_initial_state_membership_from_log_insm_is_smaller',1),
    ('get_initial_state_with_state',1),
    ('get_initial_state_last_log_gt_sm',1),
    ('get_initial_state_last_log_lt_sm',1),
    ('get_initial_state_last_log_lt_sm_past_snapshot',1),
    ('get_initial_state_sm_lt_purged',1),
    ('get_initial_state_inverted_log_order',1),
    ('get_initial_state_conflict_at_same_index',1),
    ('get_initial_state_log_ids',3),
    ('get_initial_state_re_apply_committed',1),
    ('save_vote',0),
    ('get_log_entries',0),
    ('limited_get_log_entries',0),
    ('leader_bounded_stream',0),
    ('entries_stream',0),
    ('try_get_log_entry',0),
    ('log_reader_reads_new_entries',0),
    ('initial_logs',0),
    ('get_log_state',0),
    ('get_log_id',0),
    ('last_id_in_log',1),
    ('last_applied_state',2),
    ('purge_logs_upto_0',0),
    ('purge_logs_upto_5',0),
    ('purge_logs_upto_20',0),
    ('delete_logs_after_11',0),
    ('delete_logs_after_5',0),
    ('delete_logs_after_0',0),
    ('delete_logs_after_none',0),
    ('append_to_log',0),
    ('snapshot_meta',0),
    ('snapshot_meta_optional',0),
    ('apply_single',0),
    ('apply_multiple',0),
    ('transfer_snapshot',1),
)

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
    direct_cases=[line for line in lines if line.startswith("direct generic storage original case ")]
    expected_direct=[f"direct generic storage original case {name}: ok" for name in DIRECT_GENERIC_CASES]
    direct_good=sum(line in direct_cases and direct_cases.count(line)==1 for line in expected_direct)
    print(f"direct generic original OpenRaft storage methods: {direct_good}/{len(DIRECT_GENERIC_CASES)} (independent, not raw/explicit 47)")
    if direct_cases!=expected_direct:
        problems.append("missing, duplicate, failed or out-of-order direct original generic storage method")
    case_pattern=re.compile(r"^explicit fixture case (\w+): (ok|FAILED) \(\d+ exact setup steps\)$")
    actual_cases=[line for line in lines if line.startswith("explicit fixture case ")]
    expected_cases=[f"explicit fixture case {name}: ok ({count} exact setup steps)" for name,count in EXPLICIT_FIXTURE_CASES]
    good_cases=sum(line in actual_cases and actual_cases.count(line)==1 for line in expected_cases)
    print(f"explicit fixture OpenRaft original methods: {good_cases}/{len(expected_cases)}")
    if actual_cases!=expected_cases or any(not case_pattern.fullmatch(line) for line in actual_cases):
        problems.append("explicit fixture OpenRaft case roster/order/result or exact setup count differs")
    begins=[line for line in lines if line.startswith("explicit fixture begin ")]
    if begins!=[f"explicit fixture begin {name}" for name,_ in EXPLICIT_FIXTURE_CASES]:
        problems.append("missing/duplicate/out-of-order explicit fixture start marker")
    dispatch=[m.group(1) for line in lines if (m:=re.fullmatch(r"explicit fixture dispatcher future: (\d+) bytes",line))]
    if len(dispatch)!=1 or not (0<int(dispatch[0])<=16384):
        problems.append("missing/oversize actual explicit fixture dispatcher")
    summaries=[line for line in lines if line.startswith("test result:")]
    if len(summaries)!=len(provenance.CRATES):
        problems.append("missing/duplicate actual Cargo test crate summaries")
    for line in summaries:
        if not re.fullmatch(r"test result: ok\. \d+ passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in .+",line):
            problems.append("unqualified test summary: "+line)
    if problems:
        raise ValueError("; ".join(problems))

class QualificationInputs(unittest.TestCase):
    def test_actual_red_parser_rejects_false_failure(self):
        spec=importlib.util.spec_from_file_location("red_parser",HERE/"regressions"/"verify_advanced_order_red.py")
        red=importlib.util.module_from_spec(spec);spec.loader.exec_module(red)
        lines=[f"test actual::{name} ... FAILED\n{assertion}" for name,assertion in red.CASES]
        good="\n".join(lines)+"\ntest result: FAILED. 0 passed; 2 failed; 0 ignored; 0 measured; 42 filtered out; finished in 1s"
        red.verify(good)
        for bad in (good.replace("... FAILED","... ok",1),good.replace(red.CASES[1][1],"unrelated"),
                    good.replace("2 failed","1 failed"),"error: could not compile"):
            with self.assertRaises(ValueError):red.verify(bad)

    def test_exact_subset(self):
        lock_subset.verify_subset({("a","1"):"x",("b","2"):"y"},{("a","1"):"x"})
        for bad in ({("a","1"):"changed"},{("a","2"):"x"}):
            with self.assertRaises(ValueError):
                lock_subset.verify_subset({("a","1"):"x"},bad)
    def test_actual_named_results(self):
        good="\n".join(f"test actual::{name} ... ok" for name in (*MANDATORY,OFFICIAL_STORAGE))
        good+="\n"+"\n".join(f"direct generic storage original case {name}: ok" for name in DIRECT_GENERIC_CASES)
        good+="\nexplicit fixture dispatcher future: 1272 bytes"
        good+="\n"+"\n".join(f"explicit fixture begin {name}\nexplicit fixture case {name}: ok ({count} exact setup steps)" for name,count in EXPLICIT_FIXTURE_CASES)
        one=f"\ntest result: ok. {len(MANDATORY)+1} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1s"
        workspace=HERE.parents[3]/"pangrova-metastore"/"pangrova-metastore-server"
        members=tomllib.loads((workspace/"Cargo.toml").read_text())["workspace"]["members"]
        self.assertTrue(all((workspace/member/"src/lib.rs").is_file() for member in members))
        self.assertEqual([f"crates/{name}" for name in provenance.CRATES], members)
        for invalid in (provenance.CRATES[:-1], (*provenance.CRATES, provenance.CRATES[0])):
            with self.assertRaisesRegex(ValueError, "exact MetaServer workspace"):
                provenance.verify_build("", workspace, workspace, invalid)
        summary=one*len(members)
        verify_test_log(good+summary)
        # Every library in the locked workspace must run exactly once.
        for count in (len(members)-1, len(members)+1):
            with self.assertRaisesRegex(ValueError, "missing/duplicate actual Cargo test crate summaries"):
                verify_test_log(good + one * count)
        for bad in (good.replace(MANDATORY[0], "unrelated"),
                    good.replace("qualification::cluster::", "other::cluster::"),
                    good.replace("replica::archive::tests::", "replica::snapshot::tests::"),
                    good.replace("log_store::tests::suite::", "other::suite::"),
                    good.replace("... ok","... ignored",1),
                    good+"\n"+good.splitlines()[0],
                    good+summary.replace("0 ignored","1 ignored"),
                    good.replace(OFFICIAL_STORAGE+" ... ok",OFFICIAL_STORAGE+" ... FAILED"),
                    good.replace(f"direct generic storage original case {DIRECT_GENERIC_CASES[-1]}: ok", ""),
                    good.replace(f"direct generic storage original case {DIRECT_GENERIC_CASES[0]}: ok",f"direct generic storage original case {DIRECT_GENERIC_CASES[0]}: FAILED"),
                    good+"\n"+f"direct generic storage original case {DIRECT_GENERIC_CASES[0]}: ok",
                    good.replace("explicit fixture case transfer_snapshot: ok (1 exact setup steps)",""),
                    good.replace("explicit fixture case transfer_snapshot: ok (1 exact setup steps)","explicit fixture case transfer_snapshot: FAILED (1 exact setup steps)"),
                    good.replace("explicit fixture case transfer_snapshot: ok (1 exact setup steps)","explicit fixture case transfer_snapshot: ok (0 exact setup steps)"),
                    good+"\nexplicit fixture case transfer_snapshot: ok (1 exact setup steps)",
                    good.replace("dispatcher future: 1272","dispatcher future: 16385"),
                    good.replace("explicit fixture begin transfer_snapshot",""),
                    good.replace("explicit fixture dispatcher future: 1272 bytes","")) :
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
            self.assertEqual(select(old,new,"ready_for_review"),(0,f"tested-sha={new}\nselected=false\n"))
            client=commit("pangrova-metastore/pangrova-metastore-client/src/main/java/MetaClient.java")
            self.assertEqual(select(new,client),(0,f"tested-sha={client}\nselected=true\n"))
            self.assertEqual(select(old,client,"ready_for_review"),(0,f"tested-sha={client}\nselected=true\n"))
            scoped=commit("pangrova-metastore/pangrova-metastore-server/crates/meta-storage/src/group.rs")
            self.assertEqual(select(client,scoped),(0,f"tested-sha={scoped}\nselected=true\n"))
            self.assertNotEqual(select(new,old)[0],0)
            self.assertNotEqual(select("0"*40,scoped)[0],0)
            idl=commit("pangrova-protocol/src/main/proto/pangrova/protocol/meta/v1/meta_peer.proto")
            self.assertEqual(select(scoped,idl),(0,f"tested-sha={idl}\nselected=true\n"))
            g6=commit(".pangrova/metastore-v17/qualification/g6/acceptance-map.json")
            self.assertEqual(select(idl,g6),(0,f"tested-sha={g6}\nselected=true\n"))
            self.assertEqual(select("",g6,"","workflow_dispatch"),(0,f"tested-sha={g6}\nselected=true\n"))

if __name__=="__main__":
    if len(sys.argv)==2:
        verify_test_log(Path(sys.argv[1]).read_text())
    else:
        unittest.main()
