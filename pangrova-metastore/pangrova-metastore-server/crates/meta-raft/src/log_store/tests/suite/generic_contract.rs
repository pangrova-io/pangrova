//! Direct generic OpenRaft 0.10.2 physical storage contract, precisely
//! separated from the signed application bootstrap and authorized peer install.
//! These 27 original Suite methods enter the SAME real canonical RocksDB log
//! and RaftReplica, without omitted-prefix injection or fixture authority.
//! They neither replace the unchanged raw aggregate nor the explicit original
//! 47-method qualification. The remaining 20 stock methods require synthetic
//! sparse application state or the unsigned cross-replica snapshot fixture.
//! The pinned engine initialize() creates actual membership at index ZERO;
//! product Apply retains strict contiguous index + signed genesis. The stock
//! last_membership_in_log directly starts at (1,1); transfer_snapshot starts at
//! (1,2),(3,3) and supplies a direct handle, no signed grant. Real signed
//! replicated transfer/restart/denial tests remain independent mandatory gates.
//! Upstream package source SHA256 (actual installed pinned files):
//! engine/engine_impl.rs: b118da0e9879326931670097fcdb676934ac78c59895f19bd4cae53dac266c92
//! storage/v2/raft_state_machine.rs: acd50dd83aee94c18c6a6a5dc97252fe527723a2db9e754d50232394e160451f
//! testing/log/suite.rs: c9e51dca73ea11beca29da21bc8b330cc1fc5c9636476281322b30720e130c4c
use super::concrete::{config, create};
use super::*;
use crate::replica::RaftReplica;
use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_direct_generic_openraft_storage_contract_27() {
    let c = config();
    let permits = Arc::new(Semaphore::new(2));
    let factory_permits = permits.clone();
    let builder = NativeSuiteBuilder::new(
        CanonicalLogCodec::new(c.entry),
        c.log,
        permits,
        move |fresh| create(fresh, c, factory_permits.clone()),
    )
    .unwrap();
    let cases = boxed_direct_cases(builder);
    assert!(std::mem::size_of_val(&cases) <= 64);
    cases.await;
}
#[inline(never)]
fn boxed_direct_cases<B>(builder: B) -> std::pin::Pin<Box<dyn Future<Output = ()> + 'static>>
where
    B: StoreBuilder<MetaConfig, LogStore, RaftReplica, SuiteDirectory> + Send + Sync + 'static,
{
    Box::pin(run_direct_cases(builder))
}
#[inline(never)]
async fn run_direct_cases<B>(builder: B)
where
    B: StoreBuilder<MetaConfig, LogStore, RaftReplica, SuiteDirectory> + Send + Sync + 'static,
{
    let mut attempted = 0usize;
    let mut failures = Vec::new();
    macro_rules! direct_case {
        ($name:ident) => {{
            #[inline(never)]
            fn original<B>(
                logs: LogStore,
                state: RaftReplica,
            ) -> std::pin::Pin<Box<dyn Future<Output = io::Result<()>>>>
            where
                B: StoreBuilder<MetaConfig, LogStore, RaftReplica, SuiteDirectory>
                    + Send
                    + Sync
                    + 'static,
            {
                Box::pin(
                    Suite::<MetaConfig, LogStore, RaftReplica, B, SuiteDirectory>::$name(
                        logs, state,
                    ),
                )
            }
            #[inline(never)]
            fn actual<B>(
                builder: &B,
            ) -> std::pin::Pin<Box<dyn Future<Output = io::Result<()>> + '_>>
            where
                B: StoreBuilder<MetaConfig, LogStore, RaftReplica, SuiteDirectory>
                    + Send
                    + Sync
                    + 'static,
            {
                Box::pin(async move {
                    let (guard, logs, state) = builder.build().await.map_err(ioerr)?;
                    let result = original::<B>(logs, state).await;
                    drop(guard);
                    result
                })
            }
            attempted += 1;
            let result = AssertUnwindSafe(actual(&builder)).catch_unwind().await;
            let passed = matches!(&result, Ok(Ok(())));
            println!(
                "direct generic storage original case {}: {}",
                stringify!($name),
                if passed { "ok" } else { "FAILED" }
            );
            if !passed {
                failures.push(format!("{}: {:?}", stringify!($name), result));
            }
        }};
    }
    direct_case!(last_membership_in_log_initial);
    direct_case!(last_membership_in_log_multi_step);
    direct_case!(get_membership_initial);
    direct_case!(get_membership_from_log_and_empty_sm);
    direct_case!(get_initial_state_without_init);
    direct_case!(save_vote);
    direct_case!(get_log_entries);
    direct_case!(limited_get_log_entries);
    direct_case!(leader_bounded_stream);
    direct_case!(entries_stream);
    direct_case!(try_get_log_entry);
    direct_case!(log_reader_reads_new_entries);
    direct_case!(initial_logs);
    direct_case!(get_log_state);
    direct_case!(get_log_id);
    direct_case!(purge_logs_upto_0);
    direct_case!(purge_logs_upto_5);
    direct_case!(purge_logs_upto_20);
    direct_case!(delete_logs_after_11);
    direct_case!(delete_logs_after_5);
    direct_case!(delete_logs_after_0);
    direct_case!(delete_logs_after_none);
    direct_case!(append_to_log);
    direct_case!(snapshot_meta);
    direct_case!(snapshot_meta_optional);
    direct_case!(apply_single);
    direct_case!(apply_multiple);
    assert_eq!(attempted, 27, "exact stock direct physical storage roster");
    assert!(
        failures.is_empty(),
        "actual direct generic storage contract failures: {failures:?}"
    );
}
