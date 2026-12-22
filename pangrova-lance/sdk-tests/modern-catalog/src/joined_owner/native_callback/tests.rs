use super::*;
use crate::{
    storage::exact_object::{ExactObject, ExactReadOnlyStore, MetadataReadBudget},
    storage::sdk::scoped_lance_store,
};
use std::{ffi::CString, time::Duration};

unsafe extern "C" {
    fn pangrova_joined_owner_fixture_open(
        port: u16,
        ca: *const std::ffi::c_char,
        scenario: u32,
        out: *mut LanceCJoinedReadOwner,
    ) -> i32;
    fn pangrova_joined_owner_fixture_counts(
        owner: *mut c_void,
        heads: *mut u64,
        payload_calls: *mut u64,
        requested_bytes: *mut u64,
        active: *mut u64,
    ) -> i32;
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn admitted_owner(task: Arc<JoinedReadTask>, scenario: u32) -> Arc<NativeCallbackOwner> {
    let selected: u32 = std::env::var("PANGROVA_JOINED_OWNER_FIXTURE_SCENARIO")
        .expect("Run the actual local Native owner fixture")
        .parse().unwrap();
    assert_eq!(selected, scenario);
    let port: u16 = std::env::var("PANGROVA_JOINED_OWNER_FIXTURE_PORT").unwrap().parse().unwrap();
    let ca = CString::new(std::env::var("PANGROVA_JOINED_OWNER_FIXTURE_CA").unwrap()).unwrap();
    let mut table = LanceCJoinedReadOwner {
        owner: std::ptr::null_mut(),
        stat: None,
        read: None,
        cancel: None,
        close: None,
    };
    // Existing ordinary exact Iceberg fixture owner only. This does not
    // construct or admit a managed Lance source.
    assert_eq!(unsafe {
        pangrova_joined_owner_fixture_open(port, ca.as_ptr(), scenario, &mut table)
    }, 0);
    Arc::new(unsafe { NativeCallbackOwner::take(task, table) }.unwrap())
}

fn counts(owner: &NativeCallbackOwner) -> (u64, u64, u64, u64) {
    let (mut heads, mut payload, mut bytes, mut active) = (0, 0, 0, 0);
    assert_eq!(unsafe {
        pangrova_joined_owner_fixture_counts(
            owner.lease.owner, &mut heads, &mut payload, &mut bytes, &mut active,
        )
    }, 0);
    (heads, payload, bytes, active)
}

async fn object(task: Arc<JoinedReadTask>, owner: Arc<NativeCallbackOwner>, path: &str) -> ExactObject {
    let source = JoinedReadSource::new(
        task, owner, Path::from(path), "old".to_owned(), 4,
    ).unwrap();
    ExactObject::from_joined(source, JOINED_RANGE_BYTES).await.unwrap()
}

#[test]
fn actual_native_oss_joined_owner_supplies_sdk_metadata_and_range() {
    runtime().block_on(async {
        let task = Arc::new(JoinedReadTask::default());
        let owner = admitted_owner(task.clone(), 0);
        let object = object(task.clone(), owner.clone(), "warehouse/historical.parquet").await;
        let budget = MetadataReadBudget::new(64);
        let sdk = scoped_lance_store(Arc::new(ExactReadOnlyStore::with_budget(
            object.clone(), budget.clone(),
        )));
        let actual = sdk.inner.get_opts(object.location(), GetOptions {
            head: true, ..Default::default()
        }).await.unwrap().meta;
        assert_eq!(actual.version.as_deref(), Some("old"));
        assert_eq!(actual.e_tag.as_deref(), Some("\"old-etag\""));
        assert_eq!(actual.size, 4);
        assert_eq!(actual.last_modified, chrono::DateTime::parse_from_rfc2822(
            "Wed, 21 Oct 2015 07:28:00 GMT",
        ).unwrap());
        let reader = sdk.open(object.location()).await.unwrap();
        assert_eq!(reader.get_range(0..4).await.unwrap().as_ref(), b"old!");
        assert_eq!(counts(&owner), (2, 1, 4, 0));
        assert_eq!(budget.remaining(), 60);
        task.close().await.unwrap();
        assert!(object.verify().await.is_err());
        assert_eq!(counts(&owner), (2, 1, 4, 0));
    });
}

#[test]
fn actual_native_oss_cancel_drains_dropped_sdk_callback_without_reentry() {
    runtime().block_on(async {
        let task = Arc::new(JoinedReadTask::default());
        let owner = admitted_owner(task.clone(), 1);
        let object = object(task.clone(), owner.clone(), "warehouse/blocked.parquet").await;
        let sdk = scoped_lance_store(Arc::new(ExactReadOnlyStore::with_budget(
            object.clone(), MetadataReadBudget::new(64),
        )));
        let reader = sdk.open(object.location()).await.unwrap();
        let mut entered = reader.get_range(0..4);
        let ready = std::path::PathBuf::from(
            std::env::var("PANGROVA_JOINED_OWNER_FIXTURE_READY").unwrap(),
        );
        let first_byte = async {
            tokio::time::timeout(Duration::from_secs(10), async {
                while !ready.is_file() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }).await.expect("Actual selected provider body must enter");
        };
        tokio::select! {
            _ = first_byte => {},
            _ = &mut entered => panic!("Provider fixture must hold the entered body"),
        }
        assert_eq!(counts(&owner).3, 1);
        owner.request_task_cancel();
        drop(entered);
        assert_eq!(task.pending.lock().unwrap().len(), 1);
        // A dropped SDK future has transferred the blocking handle to the
        // same task. Close awaits the genuine callback and Native drain.
        task.close().await.unwrap();
        assert!(task.pending.lock().unwrap().is_empty());
        assert_eq!(counts(&owner), (1, 1, 4, 0));
        assert!(reader.get_range(0..4).await.is_err());
        assert_eq!(counts(&owner), (1, 1, 4, 0));
    });
}
