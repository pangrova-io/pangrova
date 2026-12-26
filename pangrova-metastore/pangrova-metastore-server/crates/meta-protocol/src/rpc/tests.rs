//! Shared with the strict Java client. These vectors test field layout and
//! presence only. The authority still validates the actual operation.
use super::*;
use prost::Message;

fn canonical<T: Message + Default>(name: &str, bytes: &[u8]) {
    let value = T::decode(bytes).unwrap_or_else(|e| panic!("{name}: {e}"));
    assert_eq!(value.encode_to_vec(), bytes, "{name}");
}

#[test]
fn interleaved_oneofs_match_java_wire() {
    let vectors =
        include_str!("../../../../../pangrova-metastore-client/src/test/resources/meta-oneof.tsv");
    let mut count = 0;
    for line in vectors.lines() {
        let mut columns = line.split('\t');
        let kind = columns.next().unwrap();
        let case = columns.next().unwrap();
        let hex = columns.next().unwrap();
        assert!(columns.next().is_none() && hex.len() % 2 == 0);
        let bytes = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect::<Vec<_>>();
        let verify = match kind {
            "RootRecoveryMutationRequest" => canonical::<RootRecoveryMutationRequest>,
            "ResolveRootRecoveryOperationRequest" => {
                canonical::<ResolveRootRecoveryOperationRequest>
            }
            "RootSnapshotRoleChange" => canonical::<RootSnapshotRoleChange>,
            "RootSnapshotGrantChange" => canonical::<RootSnapshotGrantChange>,
            "RootSnapshotSlotVersion" => canonical::<RootSnapshotSlotVersion>,
            "RootSnapshotSlotObservation" => canonical::<RootSnapshotSlotObservation>,
            "ReadRootSnapshotSlotResponse" => canonical::<ReadRootSnapshotSlotResponse>,
            "MetaCoverageExtensionAuthorityObservation" => {
                canonical::<MetaCoverageExtensionAuthorityObservation>
            }
            other => panic!("unknown vector type {other}"),
        };
        verify(case, &bytes);
        count += 1;
    }
    assert_eq!(count, 185);
}
