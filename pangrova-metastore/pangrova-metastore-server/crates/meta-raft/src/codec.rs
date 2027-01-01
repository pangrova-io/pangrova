//! Isolated actual OpenRaft 0.10.2 conversion probe. No authority or server.
use meta_protocol::command::{TypedCommand, TypedResponse};
use meta_protocol::storage::entry::{EntryBody, EntryLimits, PersistedEntry};
use meta_protocol::storage::{
    CodecError, PersistedLogId, PersistedMembership, PersistedStoredMembership, PersistedVote,
};
use openraft::entry::EntryPayload;
use openraft::type_config::alias::EntryOf;
use openraft::{
    impls::{leader_id_adv::LeaderId, BasicNode, Membership},
    type_config::alias::{LogIdOf, VoteOf},
};
use std::collections::{BTreeMap, BTreeSet};

// Isolated typed command/response model. No live state-machine or service.
openraft::declare_raft_types!(pub MetaConfig: D=TypedCommand, R=TypedResponse, NodeId=u64, Term=u64,
    LeaderId=LeaderId<u64,u64>, AsyncRuntime=openraft_rt_tokio::TokioRuntime);
pub fn log_from_library(id: &LogIdOf<MetaConfig>) -> PersistedLogId {
    PersistedLogId {
        term: id.leader_id.term,
        node_id: id.leader_id.node_id,
        index: id.index,
    }
}
pub fn log_to_library(id: PersistedLogId) -> LogIdOf<MetaConfig> {
    openraft::LogId::new(
        LeaderId {
            term: id.term,
            node_id: id.node_id,
        },
        id.index,
    )
}
pub fn vote_from_library(v: &VoteOf<MetaConfig>) -> PersistedVote {
    PersistedVote {
        term: v.leader_id.term,
        node_id: v.leader_id.node_id,
        committed: v.committed,
    }
}
pub fn vote_to_library(v: PersistedVote) -> VoteOf<MetaConfig> {
    if v.committed {
        openraft::impls::Vote::new_committed(v.term, v.node_id)
    } else {
        openraft::impls::Vote::new(v.term, v.node_id)
    }
}
pub fn membership_from_library(m: &Membership<u64, BasicNode>) -> PersistedMembership {
    PersistedMembership {
        configs: m
            .get_joint_config()
            .iter()
            .map(|s| s.iter().copied().collect())
            .collect(),
        nodes: m
            .nodes()
            .map(|(id, node)| (*id, node.addr.clone()))
            .collect(),
    }
}
fn membership_to_library(m: PersistedMembership) -> Result<Membership<u64, BasicNode>, CodecError> {
    let configs: Vec<BTreeSet<u64>> = m
        .configs
        .into_iter()
        .map(|v| v.into_iter().collect())
        .collect();
    let nodes: BTreeMap<u64, BasicNode> = m
        .nodes
        .into_iter()
        .map(|(id, addr)| (id, BasicNode { addr }))
        .collect();
    Membership::new(configs, nodes).map_err(|_| CodecError::Inconsistent)
}

pub type LibraryStoredMembership =
    openraft::StoredMembership<LeaderId<u64, u64>, Membership<u64, BasicNode>>;
pub fn stored_from_library(m: &LibraryStoredMembership) -> PersistedStoredMembership {
    PersistedStoredMembership {
        log_id: m.log_id().as_ref().map(log_from_library),
        membership: membership_from_library(m.membership()),
    }
}
pub(crate) fn stored_to_library(
    m: PersistedStoredMembership,
) -> Result<LibraryStoredMembership, CodecError> {
    Ok(openraft::StoredMembership::new(
        m.log_id.map(log_to_library),
        membership_to_library(m.membership)?,
    ))
}
#[test]
fn library_advanced_log_vote_lossless() {
    fn selected<
        C: openraft::RaftTypeConfig<LeaderId = LeaderId<u64, u64>, Term = u64, NodeId = u64>,
    >() {
    }
    selected::<MetaConfig>();
    for (term, node, index) in [
        (0, 0, 0),
        (5, 1, 9),
        (5, 2, 9),
        (u64::MAX, u64::MAX, u64::MAX),
    ] {
        let original = openraft::LogId::new(
            LeaderId {
                term,
                node_id: node,
            },
            index,
        );
        let wire = log_from_library(&original).encode().unwrap();
        assert_eq!(
            log_to_library(PersistedLogId::decode(&wire).unwrap()),
            original
        );
        for committed in [false, true] {
            let v = if committed {
                openraft::impls::Vote::<LeaderId<u64, u64>>::new_committed(term, node)
            } else {
                openraft::impls::Vote::<LeaderId<u64, u64>>::new(term, node)
            };
            let wire = vote_from_library(&v).encode().unwrap();
            assert_eq!(vote_to_library(PersistedVote::decode(&wire).unwrap()), v);
        }
    }
    let lower = openraft::LogId::new(
        LeaderId {
            term: 5,
            node_id: 1,
        },
        9,
    );
    let higher = openraft::LogId::new(
        LeaderId {
            term: 5,
            node_id: 2,
        },
        9,
    );
    assert!(lower < higher);
    assert_ne!(
        log_from_library(&lower).encode().unwrap(),
        log_from_library(&higher).encode().unwrap()
    );
}
#[test]
fn library_joint_membership_preserved_including_empty_and_learners() {
    let limits = meta_protocol::storage::MembershipLimits {
        max_configs: 4,
        max_voters_per_config: 10,
        max_nodes: 20,
        max_endpoint_bytes: 256,
        max_payload_bytes: 4096,
    };
    let nodes = BTreeMap::from([
        (0, BasicNode { addr: "".into() }),
        (
            1,
            BasicNode {
                addr: "node1:8000".into(),
            },
        ),
        (
            2,
            BasicNode {
                addr: "node2:8000".into(),
            },
        ),
        (
            3,
            BasicNode {
                addr: "node3:8000".into(),
            },
        ),
        (
            u64::MAX,
            BasicNode {
                addr: "learner:8000".into(),
            },
        ),
    ]);
    let original = Membership::new(
        vec![BTreeSet::from([0, 1, 2]), BTreeSet::from([1, 2, 3])],
        nodes,
    )
    .unwrap();
    let wire = membership_from_library(&original)
        .encode_payload(limits)
        .unwrap();
    assert_eq!(
        membership_to_library(PersistedMembership::decode_payload(&wire, limits).unwrap()).unwrap(),
        original
    );
    let ids = [
        None,
        Some(openraft::LogId::new(
            LeaderId {
                term: 0,
                node_id: 0,
            },
            0,
        )),
        Some(openraft::LogId::new(
            LeaderId {
                term: 5,
                node_id: 1,
            },
            9,
        )),
        Some(openraft::LogId::new(
            LeaderId {
                term: 5,
                node_id: 2,
            },
            9,
        )),
    ];
    let mut encoded = Vec::new();
    for id in ids {
        let stored = openraft::StoredMembership::new(id, original.clone());
        let wire = stored_from_library(&stored).encode(limits).unwrap();
        assert_eq!(
            stored_to_library(PersistedStoredMembership::decode(&wire, limits).unwrap()).unwrap(),
            stored
        );
        encoded.push(wire);
    }
    assert_ne!(encoded[0], encoded[1]);
    assert_ne!(encoded[2], encoded[3]);
    let empty = Membership::<u64, BasicNode>::default();
    let stored = LibraryStoredMembership::default();
    let wire = stored_from_library(&stored).encode(limits).unwrap();
    assert_eq!(
        stored_to_library(PersistedStoredMembership::decode(&wire, limits).unwrap()).unwrap(),
        stored
    );
    assert_eq!(stored.membership(), &empty);
}
#[test]
fn exact_hard_state_format_keys_distinct_from_storage_identity() {
    use meta_protocol::storage::*;
    let keys = [VOTE_KEY, COMMITTED_KEY, PURGED_KEY, FIRST_KEY, LAST_KEY];
    assert_eq!(keys.iter().copied().collect::<BTreeSet<_>>().len(), 5);
    assert!(keys.iter().all(|k| k[0] == 1));
    assert!(!STORAGE_FORMAT.is_empty());
}

pub(crate) fn entry_from_library(e: &EntryOf<MetaConfig>) -> PersistedEntry {
    let body = match &e.payload {
        EntryPayload::Blank => EntryBody::Blank,
        EntryPayload::Membership(m) => EntryBody::Membership(membership_from_library(m)),
        EntryPayload::Normal(c) => EntryBody::Normal(c.clone()),
    };
    PersistedEntry {
        log_id: log_from_library(&e.log_id),
        body,
    }
}
fn entry_to_library(e: PersistedEntry) -> Result<EntryOf<MetaConfig>, CodecError> {
    let payload = match e.body {
        EntryBody::Blank => EntryPayload::Blank,
        EntryBody::Membership(m) => EntryPayload::Membership(membership_to_library(m)?),
        EntryBody::Normal(c) => EntryPayload::Normal(c),
    };
    Ok(openraft::impls::Entry {
        log_id: log_to_library(e.log_id),
        payload,
    })
}
/// The concrete log adapter delegates these exact library conversions; no duplicate codec.
pub fn encode_entry(e: &EntryOf<MetaConfig>, limits: EntryLimits) -> Result<Vec<u8>, CodecError> {
    entry_from_library(e).encode(limits)
}
pub fn decode_entry(
    expected_index: u64,
    bytes: &[u8],
    limits: EntryLimits,
) -> Result<EntryOf<MetaConfig>, CodecError> {
    entry_to_library(PersistedEntry::decode(expected_index, bytes, limits)?)
}
#[test]
fn actual_typed_entry_roundtrip_key_and_feature_fences() {
    let limits = EntryLimits {
        max_entry_payload_bytes: 65536,
        max_command_bytes: 32768,
        membership: meta_protocol::storage::MembershipLimits {
            max_configs: 4,
            max_voters_per_config: 10,
            max_nodes: 20,
            max_endpoint_bytes: 256,
            max_payload_bytes: 4096,
        },
        supported_features:
            meta_protocol::execution::owner::ExecutionOwnerCommand::REQUIRED_FEATURES,
    };
    let blank = EntryOf::<MetaConfig> {
        log_id: openraft::LogId::new(
            LeaderId {
                term: 0,
                node_id: 0,
            },
            0,
        ),
        payload: EntryPayload::Blank,
    };
    let member = EntryOf::<MetaConfig> {
        log_id: openraft::LogId::new(
            LeaderId {
                term: 5,
                node_id: 1,
            },
            7,
        ),
        payload: EntryPayload::Membership(
            Membership::new(
                vec![BTreeSet::from([0, 1]), BTreeSet::from([1, 2])],
                BTreeMap::from([
                    (0, BasicNode { addr: "a".into() }),
                    (1, BasicNode { addr: "b".into() }),
                    (2, BasicNode { addr: "c".into() }),
                    (
                        3,
                        BasicNode {
                            addr: "learner".into(),
                        },
                    ),
                ]),
            )
            .unwrap(),
        ),
    };
    let normal = EntryOf::<MetaConfig> {
        log_id: openraft::LogId::new(
            LeaderId {
                term: 5,
                node_id: 2,
            },
            8,
        ),
        payload: EntryPayload::Normal(TypedCommand::ExecutionOwner(entry_command_fixture())),
    };
    for e in [blank, member, normal.clone()] {
        let persisted = entry_from_library(&e);
        let bytes = encode_entry(&e, limits).unwrap();
        assert_eq!(bytes, persisted.encode(limits).unwrap());
        assert_eq!(decode_entry(e.log_id.index, &bytes, limits).unwrap(), e);
        assert_eq!(
            PersistedEntry::decode(e.log_id.index.wrapping_add(1), &bytes, limits),
            Err(CodecError::Inconsistent)
        );
        let mut corrupt = bytes.clone();
        let i = corrupt.len() - 1;
        corrupt[i] ^= 1;
        assert_eq!(
            PersistedEntry::decode(e.log_id.index, &corrupt, limits),
            Err(CodecError::Checksum)
        );
    }
    let bytes = entry_from_library(&normal).encode(limits).unwrap();
    let unsupported = EntryLimits {
        supported_features: 0,
        ..limits
    };
    assert_eq!(
        PersistedEntry::decode(8, &bytes, unsupported),
        Err(CodecError::Feature)
    );
    assert_eq!(
        entry_from_library(&normal).encode(unsupported),
        Err(CodecError::Feature)
    );
}

pub fn decode_stored_membership(
    bytes: &[u8],
    limits: meta_protocol::storage::MembershipLimits,
) -> Result<LibraryStoredMembership, CodecError> {
    stored_to_library(PersistedStoredMembership::decode(bytes, limits)?)
}

#[cfg(test)]
pub(crate) fn entry_command_fixture() -> meta_protocol::execution::owner::ExecutionOwnerCommand {
    use meta_protocol::{
        command::{InstantValue, MetaScopeRoute},
        coordinator::{CoordinatorFence, CoordinatorIdentity},
        execution::owner::{ExecutionAction, ExecutionOwnerCommand, ExecutionOwnerIntent},
        root::directory::EXECUTION_OWNER_SCOPE,
    };
    let route = MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group-A".to_vec(),
        scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
        owner_epoch: (1u64 << 63) + 1,
        directory_revision: 3,
        authority_epoch: 4,
    };
    let intent = ExecutionOwnerIntent {
        operation_id: b"op-a".to_vec(),
        execution_id: String::new(),
        owner: CoordinatorFence {
            identity: CoordinatorIdentity {
                coordinator_id: " coordinator-执行 ".into(),
                incarnation: "inc-ß".into(),
            },
            generation: 7,
            token: 11,
        },
        action: ExecutionAction::RenewOwned {
            lease_millis: 30_000,
        },
        absolute_deadline: InstantValue {
            epoch_second: 1798000000,
            nano: 2000,
        },
    };
    ExecutionOwnerCommand::from_intent(
        &intent,
        route,
        [7; 32],
        5,
        InstantValue {
            epoch_second: 1798000000,
            nano: 1000,
        },
        1,
        None,
    )
    .unwrap()
}
