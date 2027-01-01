//! Coordinator-only Semantic View reads. Do not expose object bodies or caller-selected grants.
use super::{codec::failure, transport::SEMANTIC_RESPONSE_BYTES, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_route, wire_time};
use meta_protocol::{
    rpc as wire,
    source::semantic::{
        SemanticPurpose, SemanticQuery, SemanticResult, SemanticScope, SemanticValidation,
    },
};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use tonic::{Response, Status};
use wire::{
    read_semantic_view_request::Query, read_semantic_view_response::Result as Reply,
    semantic_view_observation::Value,
};

fn decode(scope: &SemanticScope, query: Query) -> Result<SemanticQuery, Status> {
    if scope.authorization_revision == 0
        || scope.principal.trim().is_empty()
        || scope.principal.contains('\0')
        || scope.principal.encode_utf16().count() > 512
    {
        return Err(invalid("exact Semantic View statement scope"));
    }
    let result = match query {
        Query::Version(v) => SemanticQuery::Version {
            purpose: match v.purpose() {
                wire::semantic_version_query::Purpose::Create => SemanticPurpose::Create,
                wire::semantic_version_query::Purpose::Publish => SemanticPurpose::Publish,
                _ => return Err(invalid("explicit Semantic View operation")),
            },
            view: v.view,
            version: v.version,
        },
        Query::Publication(v) => SemanticQuery::Publication { view: v.view },
        Query::Statuses(v) => SemanticQuery::Statuses { limit: v.limit },
    };
    result
        .validate(&scope.tenant, &scope.catalog, &scope.schema)
        .map_err(|_| invalid("bounded Semantic View query"))?;
    Ok(result)
}

fn project(result: SemanticResult) -> Result<Value, ReadFailure> {
    Ok(match result {
        SemanticResult::Version(None) | SemanticResult::Publication(None) => {
            Value::Absent(wire::SemanticAbsent {})
        }
        SemanticResult::Version(Some(v)) => {
            let reference = v
                .definition_reference()
                .map_err(|_| ReadFailure::Unavailable)?;
            let diagnostic = match v.validation {
                SemanticValidation::Validated => None,
                SemanticValidation::Invalid(message) => Some(message),
            };
            Value::Version(wire::SemanticVersionObservation {
                view: v.id.view,
                version: v.version,
                owner_principal: v.owner.principal,
                created_at: Some(wire_time(v.created_at)),
                canonical_definition_ref: reference,
                definition_sha256: v.definition_sha256.to_vec(),
                sources: v
                    .sources
                    .into_iter()
                    .map(|t| wire::SemanticSourceTable {
                        catalog: t.catalog,
                        schema: t.schema,
                        table: t.table,
                    })
                    .collect(),
                validated: Some(diagnostic.is_none()),
                diagnostic,
            })
        }
        SemanticResult::Publication(Some(p)) => {
            Value::Publication(wire::SemanticPublicationObservation {
                view: p.id.view,
                active_version: p.active_version,
                epoch: p.epoch,
                publisher_principal: p.publisher.principal,
                published_at: Some(wire_time(p.published_at)),
            })
        }
        SemanticResult::Statuses(rows) => Value::Statuses(wire::SemanticStatuses {
            rows: rows
                .into_iter()
                .map(|s| wire::SemanticStatusObservation {
                    view: s.view,
                    version: s.version,
                    owner_principal: s.owner_principal,
                    validated: Some(s.validated),
                    created_at: Some(wire_time(s.created_at)),
                    active_version: s.active_version,
                    publication_epoch: s.publication_epoch,
                })
                .collect(),
        }),
        SemanticResult::TooMany => Value::TooMany(wire::SemanticTooMany {}),
    })
}

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadSemanticViewRequest,
) -> Result<Response<wire::ReadSemanticViewResponse>, Status> {
    let target = route(required(request.route, "exact source route")?)?;
    let absolute = time(required(
        request.absolute_deadline,
        "exact Semantic View deadline",
    )?)?;
    let scope = SemanticScope {
        tenant: request.tenant,
        principal: request.principal,
        catalog: request.catalog,
        schema: request.schema,
        authorization_revision: request.expected_authorization_revision,
    };
    let query = decode(
        &scope,
        required(request.query, "exact Semantic View selection")?,
    )?;
    let response = async {
        let deadline = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let read = service
            .root
            .read_semantic_view(
                target,
                scope.clone(),
                query,
                certificate,
                deadline,
                service.clock.clone(),
            )
            .await?;
        if read.value.authorization_revision != scope.authorization_revision {
            return Err(ReadFailure::PermissionDenied);
        }
        let response = wire::ReadSemanticViewResponse {
            result: Some(Reply::Observation(wire::SemanticViewObservation {
                route: Some(wire_route(read.route)),
                applied: Some(wire_log(read.applied)),
                observed_at: Some(wire_time(read.observed)),
                observation_expires_at: Some(wire_time(read.expires_at)),
                tenant: scope.tenant,
                principal: scope.principal,
                catalog: scope.catalog,
                schema: scope.schema,
                authorization_revision: scope.authorization_revision,
                value: Some(project(read.value.result)?),
            })),
        };
        if prost::Message::encoded_len(&response) > SEMANTIC_RESPONSE_BYTES {
            return Err(ReadFailure::Unavailable);
        }
        read.publication.check(service.clock.as_ref())?;
        Ok(response)
    }
    .await
    .unwrap_or_else(|error| wire::ReadSemanticViewResponse {
        result: Some(Reply::Unavailable(failure(error))),
    });
    Ok(Response::new(response))
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::{command::InstantValue, source::semantic::SemanticStatus};

    fn scope() -> SemanticScope {
        SemanticScope {
            tenant: "tenant".into(),
            principal: "actor".into(),
            catalog: "lake".into(),
            schema: "db".into(),
            authorization_revision: 15,
        }
    }

    fn version(purpose: i32, version: u64) -> Query {
        Query::Version(wire::SemanticVersionQuery {
            view: "cost".into(),
            version,
            purpose,
        })
    }

    #[test]
    fn exact_purpose_revision_and_version_are_required() {
        for (purpose, expected) in [(1, SemanticPurpose::Create), (2, SemanticPurpose::Publish)] {
            assert_eq!(
                decode(&scope(), version(purpose, 9)).unwrap(),
                SemanticQuery::Version {
                    view: "cost".into(),
                    version: 9,
                    purpose: expected
                }
            );
        }
        for invalid in [
            version(0, 1),
            version(3, 1),
            version(1, 0),
            version(2, u64::MAX),
        ] {
            assert!(decode(&scope(), invalid).is_err());
        }
        let mut changed = scope();
        changed.authorization_revision = 0;
        assert!(decode(&changed, version(1, 1)).is_err());
        for field in ["", "*", "a\0b"] {
            assert!(decode(
                &scope(),
                Query::Publication(wire::SemanticPublicationQuery { view: field.into() })
            )
            .is_err());
        }
    }

    #[test]
    fn explicit_absence_is_distinct_from_overflow_and_an_empty_roster() {
        for limit in [0, 10_001] {
            assert!(decode(
                &scope(),
                Query::Statuses(wire::SemanticStatusQuery { limit })
            )
            .is_err());
        }
        assert!(matches!(
            project(SemanticResult::Version(None)),
            Ok(Value::Absent(_))
        ));
        assert!(matches!(
            project(SemanticResult::Publication(None)),
            Ok(Value::Absent(_))
        ));
        assert!(matches!(
            project(SemanticResult::TooMany),
            Ok(Value::TooMany(_))
        ));
        assert!(
            matches!(project(SemanticResult::Statuses(vec![])),Ok(Value::Statuses(s)) if s.rows.is_empty())
        );
    }

    #[test]
    fn status_preserves_explicit_invalid_and_published_epoch() {
        let status = SemanticStatus {
            view: "cost".into(),
            version: 2,
            owner_principal: "actor".into(),
            validated: false,
            created_at: InstantValue {
                epoch_second: 10,
                nano: 1000,
            },
            active_version: Some(1),
            publication_epoch: 3,
        };
        let Value::Statuses(result) = project(SemanticResult::Statuses(vec![status])).unwrap()
        else {
            panic!("status")
        };
        let row = &result.rows[0];
        assert_eq!(row.validated, Some(false));
        assert_eq!(row.active_version, Some(1));
        assert_eq!(row.publication_epoch, 3);
        assert_eq!(row.version, 2);
    }
}
