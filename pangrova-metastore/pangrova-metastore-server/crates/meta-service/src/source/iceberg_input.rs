// SPDX-License-Identifier: Apache-2.0
//! Metadata observations expose only a complete policy and the exact authorized version.
use super::{codec::failure, transport::QUALITY_RESPONSE_BYTES, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_route, wire_time};
use meta_protocol::{
    managed::iceberg::{IcebergInputRequest, IcebergReadPurpose, IcebergSnapshot},
    rpc::{
        self as wire, read_iceberg_input_request::Purpose,
        read_iceberg_input_response::Result as Reply,
    },
    source::publication::DdlExecutionOwner,
};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use tonic::{Response, Status};

fn decode(request: wire::ReadIcebergInputRequest) -> Result<IcebergInputRequest, Status> {
    let purpose = match required(request.purpose, "Iceberg input purpose")? {
        Purpose::Select(_) => IcebergReadPurpose::Select,
        Purpose::Write(_) => IcebergReadPurpose::Write,
        Purpose::EmptyDeclaration(e) => IcebergReadPurpose::EmptyDeclaration {
            owner:DdlExecutionOwner {
                execution_id:e.execution_id, owner_id:e.owner_id, owner_incarnation:e.owner_incarnation,
                fence:e.fence, coordinator_certificate_sha256:e.coordinator_certificate_sha256.try_into()
                    .map_err(|_|invalid("empty declaration Coordinator identity"))?,
                coordinator_enrollment_revision:e.coordinator_enrollment_revision,
            },
            acceptance_sha256:e.acceptance_sha256.try_into().map_err(|_|invalid("original accepted query"))?,
        },
        Purpose::MaterializationReader(reader) => {
            let intent = meta_protocol::source::materialization::ReaderIntent::decode(&reader.canonical_reader_intent)
                .map_err(|_| invalid("exact materialization reader intent"))?;
            if reader.columns.is_empty() || reader.columns.len() > 1024 {
                return Err(invalid("bounded materialization output roster"));
            }
            IcebergReadPurpose::MaterializationReader {
                intent: Box::new(intent),
                pin_revision: reader.pin_revision,
                columns: reader.columns.into_iter().map(|column| meta_protocol::source::acl::ReadColumn {
                    field_id: column.field_id, name: column.name, readable: true, mask: None,
                }).collect(),
            }
        }
        Purpose::DatasetSnapshot(r) => {
            use meta_protocol::source::training::{Key,ordinary::Read};
            let d=required(r.dataset,"original Dataset version")?;
            IcebergReadPurpose::DatasetSnapshot(Box::new(Read{
                dataset:Key{tenant:d.tenant,catalog:d.catalog,schema:d.schema,dataset:d.name,version:d.version},
                hold:r.source_hold_sha256.try_into().map_err(|_|invalid("Dataset source hold"))?,
                lease:r.read_lease_identity_sha256.try_into().map_err(|_|invalid("Dataset lease"))?,
                manifest:r.dataset_manifest_sha256.try_into().map_err(|_|invalid("Dataset version manifest"))?,
                execution:r.original_read_id,acceptance:r.acceptance_sha256.try_into().map_err(|_|invalid("Dataset foreground acceptance"))?,
            }))
        }
        Purpose::Quality(q) => IcebergReadPurpose::Quality {
            parent: DdlExecutionOwner {
                execution_id: q.parent_execution_id,
                owner_id: q.owner_id,
                owner_incarnation: q.owner_incarnation,
                fence: required(q.fence, "parent fence")?,
                coordinator_certificate_sha256: q
                    .coordinator_certificate_sha256
                    .try_into()
                    .map_err(|_| invalid("Coordinator identity"))?,
                coordinator_enrollment_revision: required(
                    q.coordinator_enrollment_revision,
                    "Coordinator enrollment",
                )?,
            },
            acceptance_sha256: q
                .acceptance_sha256
                .try_into()
                .map_err(|_| invalid("accepted query"))?,
            child_execution_id: q.child_execution_id,
            child_token: required(q.child_token, "borrowed fencing token")?,
            rule_id: required(q.rule_id, "rule identity")?,
            write_commit_fingerprint: q
                .write_commit_fingerprint
                .map(|f| f.try_into().map_err(|_| invalid("write fingerprint")))
                .transpose()?,
            rule_revision: required(q.rule_revision, "rule revision")?,
        },
    };
    let snapshot = request
        .snapshot
        .map(|s| {
            Ok::<_, Status>(IcebergSnapshot {
                head_revision: required(s.head_revision, "table head")?,
                snapshot_id: if matches!(purpose, IcebergReadPurpose::Write | IcebergReadPurpose::EmptyDeclaration { .. })
                    && s.snapshot_id.is_none() {
                    0
                } else {
                    required(s.snapshot_id, "snapshot")?
                },
                head_sha256: s
                    .head_sha256
                    .try_into()
                    .map_err(|_| invalid("head commitment"))?,
            })
        })
        .transpose()?;
    let input = IcebergInputRequest {
        tenant: request.tenant,
        principal: request.principal,
        authorization_revision: required(request.authorization_revision, "authorization revision")?,
        catalog: request.catalog,
        catalog_incarnation: request.catalog_incarnation,
        catalog_revision: required(request.catalog_revision, "catalog revision")?,
        schema: request.schema,
        table: request.table,
        table_uuid: request
            .table_uuid
            .map(|id| id.try_into().map_err(|_| invalid("native table UUID")))
            .transpose()?,
        snapshot,
        purpose,
    };
    input.validate().map_err(|_| invalid("Iceberg input"))?;
    Ok(input)
}

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadIcebergInputRequest,
) -> Result<Response<wire::ReadIcebergInputResponse>, Status> {
    let target = route(required(request.route.clone(), "exact source route")?)?;
    let absolute = time(required(
        request.absolute_deadline,
        "Iceberg input deadline",
    )?)?;
    let input = decode(request.clone())?;
    let response = async {
        let deadline = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let read = service
            .root
            .read_iceberg_input(target, input, certificate, deadline, service.clock.clone())
            .await?;
        use meta_protocol::managed::iceberg::IcebergInputProvenance;
        use wire::iceberg_input_observation::Provenance;
        let value = read.value;
        let canonical_metadata_ref = value
            .metadata_reference()
            .map_err(|_| ReadFailure::Unavailable)?;
        let signed_roster_sha256 = if value.policy.members.is_empty() {
            None
        } else if value.provenance == IcebergInputProvenance::SignedMetadata {
            Some(
                value
                    .policy
                    .roster_sha256()
                    .map_err(|_| ReadFailure::Unavailable)?
                    .to_vec(),
            )
        } else {
            return Err(ReadFailure::Unavailable);
        };
        let members = value
            .policy
            .members
            .iter()
            .map(|member| {
                Ok(wire::IcebergReadMember {
                    role: member.role as i32,
                    canonical_ref: member
                        .canonical_reference()
                        .map_err(|_| ReadFailure::Unavailable)?,
                })
            })
            .collect::<Result<Vec<_>, ReadFailure>>()?;
        let native_membership_evidence = match &value.provenance {
            IcebergInputProvenance::NativeMembershipEvidence{canonical,..} => Some(canonical.clone()),
            _=>None,
        };
        let response = wire::ReadIcebergInputResponse {
            result: Some(Reply::Observation(wire::IcebergInputObservation {
                route: Some(wire_route(read.route)),
                applied: Some(wire_log(read.applied)),
                observed_at: Some(wire_time(read.observed)),
                observation_expires_at: Some(wire_time(read.expires_at)),
                selection: Some(request),
                table_uuid: value.table.table_uuid.to_vec(),
                table_location: value.table.location,
                metadata_location: value.table.metadata_location,
                previous_metadata_location: value.table.previous_metadata_location,
                format_version: value.table.format_version.into(),
                snapshot: Some(wire::IcebergInputSnapshot {
                    head_revision: Some(value.snapshot.head_revision),
                    snapshot_id: (value.snapshot.snapshot_id != 0)
                        .then_some(value.snapshot.snapshot_id),
                    head_sha256: value.snapshot.head_sha256.to_vec(),
                }),
                canonical_metadata_ref,
                signed_roster_sha256,
                members,
                provenance: Some(match value.provenance {
                    IcebergInputProvenance::OrdinaryPositiveWrite {policy,membership,fingerprint,sequence,canonical} =>
                        Provenance::OrdinaryPositiveParent(wire::OrdinaryIcebergPositiveParent {
                            write_policy_sha256:policy.to_vec(),accepted_membership_sha256:membership.to_vec(),
                            accepted_fingerprint_sha256:fingerprint.to_vec(),sequence_number:sequence,canonical_native_membership_evidence:canonical}),
                    IcebergInputProvenance::OrdinaryFirstWrite(digest)=>Provenance::OrdinaryWriteSha256(digest.to_vec()),
                    IcebergInputProvenance::EmptyDeclaration(digest)=>Provenance::EmptyDeclarationSha256(digest.to_vec()),
                    IcebergInputProvenance::GeneratedWrite(digest) => {
                        Provenance::GeneratedWriteSha256(digest.to_vec())
                    }
                    IcebergInputProvenance::SignedMetadata => Provenance::SignedMetadataSha256(
                        value.policy.metadata.content_sha256.to_vec(),
                    ),
                    IcebergInputProvenance::NativeMembership(digest) | IcebergInputProvenance::NativeMembershipEvidence{digest,..} => {
                        Provenance::MembershipSha256(digest.to_vec())
                    }
                }),
                native_membership_evidence,
                column_tag_revision: Some(value.table.column_tags.revision),
                row_filter: value.policy.row_filter,
                columns: value
                    .policy
                    .columns
                    .into_iter()
                    .map(|column| wire::IcebergReadColumn {
                        field_id: Some(column.field_id),
                        name: column.name,
                        readable: Some(column.readable),
                        mask: column.mask,
                        column_tags: value
                            .table
                            .column_tags
                            .bindings
                            .iter()
                            .filter(|((field, _), _)| *field == column.field_id)
                            .map(|((_, key), tag)| wire::ManagedIcebergProperty {
                                key: key.clone(),
                                value: tag.clone(),
                            })
                            .collect(),
                    })
                    .collect(),
            })),
        };
        if prost::Message::encoded_len(&response) > QUALITY_RESPONSE_BYTES {
            return Err(ReadFailure::Unavailable);
        }
        read.publication.check(service.clock.as_ref())?;
        Ok(response)
    }
    .await
    .unwrap_or_else(|error| wire::ReadIcebergInputResponse {
        result: Some(Reply::Unavailable(failure(error))),
    });
    Ok(Response::new(response))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn select() -> wire::ReadIcebergInputRequest {
        wire::ReadIcebergInputRequest {
            tenant: "tenant".into(),
            principal: "alice".into(),
            authorization_revision: Some(3),
            catalog: "lake".into(),
            catalog_incarnation: "inc".into(),
            catalog_revision: Some(2),
            schema: "sales".into(),
            table: "orders".into(),
            purpose: Some(Purpose::Select(wire::IcebergMetadataSelection {})),
            ..Default::default()
        }
    }

    #[test]
    fn discovery_allows_unpinned_select_but_rejects_missing_purpose_and_reserved_tables() {
        assert_eq!(
            decode(select()).unwrap().purpose,
            IcebergReadPurpose::Select
        );
        for change in 0..8 {
            let mut request = select();
            match change {
                0 => request.purpose = None,
                1 => request.table_uuid = Some(vec![9; 15]),
                2 => request.table_uuid = Some(vec![0; 16]),
                3 => request.catalog_revision = None,
                4 => request.authorization_revision = Some(0),
                5 => request.schema = "__pangrova_materializations".into(),
                6 => request.table = "__PANGROVA_MAT_private".into(),
                _ => request.snapshot = Some(Default::default()),
            }
            assert_eq!(
                decode(request).unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        }
    }

    #[test]
    fn principal_respects_both_acl_and_sql_owner_bounds() {
        let request = |principal| {
            decode(wire::ReadIcebergInputRequest {
                principal,
                ..select()
            })
        };
        assert!(request("a".repeat(512)).is_ok());
        assert!(request("é".repeat(512)).is_ok());
        assert!(request("a".repeat(513)).is_err());
        assert!(request("表".repeat(342)).is_err());
        assert!(request("*".into()).is_err());
        assert!(request("a\0b".into()).is_err());
        let table = wire::ReadIcebergInputRequest {
            table: "t".repeat(257),
            ..select()
        };
        assert!(decode(table).is_err());
    }

    #[test]
    fn quality_requires_exact_parent_child_and_snapshot_proof() {
        let mut pinned = select();
        pinned.table_uuid = Some(vec![1; 16]);
        pinned.snapshot = Some(wire::IcebergInputSnapshot {
            head_revision: Some(2),
            snapshot_id: Some(428),
            head_sha256: vec![7; 32],
        });
        pinned.purpose = Some(Purpose::Quality(wire::IcebergQualitySelection {
            parent_execution_id: "parent".into(),
            owner_id: "coordinator".into(),
            owner_incarnation: "process".into(),
            fence: Some(9),
            coordinator_certificate_sha256: vec![1; 32],
            coordinator_enrollment_revision: Some(5),
            acceptance_sha256: vec![2; 32],
            child_execution_id: "child".into(),
            child_token: Some(10),
            rule_id: Some(8),
            rule_revision: Some(12),
            write_commit_fingerprint: None,
        }));
        assert!(matches!(
            decode(pinned.clone()).unwrap().purpose,
            IcebergReadPurpose::Quality { .. }
        ));
        for change in 0..11 {
            let mut req = pinned.clone();
            let Some(Purpose::Quality(choice)) = &mut req.purpose else {
                unreachable!()
            };
            match change {
                0 => req.snapshot = None,
                1 => req.table_uuid = None,
                2 => req.snapshot.as_mut().unwrap().head_sha256 = vec![0; 32],
                3 => req.snapshot.as_mut().unwrap().snapshot_id = None,
                4 => choice.child_execution_id = choice.parent_execution_id.clone(),
                5 => choice.child_token = choice.fence,
                6 => choice.coordinator_certificate_sha256.clear(),
                7 => choice.coordinator_enrollment_revision = Some(0),
                8 => choice.rule_id = Some(13),
                9 => choice.acceptance_sha256 = vec![0; 32],
                _ => choice.fence = None,
            }
            assert_eq!(
                decode(req).unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        }
    }
}
