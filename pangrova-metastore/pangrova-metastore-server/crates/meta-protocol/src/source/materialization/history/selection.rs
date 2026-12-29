// SPDX-License-Identifier: Apache-2.0
//! Business selection over decoded, authoritative history facts.
//! The caller supplies the tenant and, for a scoped query, the original object
//! incarnation after the normal access decision. Selection is not authorization
//! and neither reads storage nor creates or infers history facts.
use super::{CodecError, DependencyHistory, GcHistory, HistoryObject, RefreshHistory};
use crate::command::InstantValue;
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
};

pub const MAX_HISTORY_ROWS: usize = 1000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryScope {
    tenant: String,
    object: Option<HistoryObject>,
}

impl HistoryScope {
    pub fn tenant(tenant: String) -> Result<Self, CodecError> {
        super::identifier(&tenant)?;
        Ok(Self {
            tenant,
            object: None,
        })
    }

    pub fn object(object: HistoryObject) -> Result<Self, CodecError> {
        object.append(&mut Vec::new())?;
        Ok(Self {
            tenant: object.name.tenant.clone(),
            object: Some(object),
        })
    }

    fn matches(&self, object: &HistoryObject) -> Result<bool, CodecError> {
        if self.tenant != object.name.tenant {
            return Err(CodecError::Inconsistent);
        }
        Ok(self
            .object
            .as_ref()
            .is_none_or(|selected| selected == object))
    }

    /// A logical edge is in scope when either complete endpoint is the selected
    /// object. A tenant mismatch denotes invalid input from the upstream reader.
    pub fn dependency(&self, edge: &DependencyHistory) -> Result<bool, CodecError> {
        let downstream = self.matches(&edge.downstream)?;
        let upstream = self.matches(&edge.upstream)?;
        Ok(downstream || upstream)
    }
}

/// The most recent history rows are selected before the caller's row visibility
/// projection. The window is bounded regardless of the source iterator size.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryWindow {
    scope: HistoryScope,
    limit: usize,
}

impl HistoryWindow {
    pub fn new(scope: HistoryScope, limit: usize) -> Result<Self, CodecError> {
        if !(1..=MAX_HISTORY_ROWS).contains(&limit) {
            return Err(CodecError::Bounds);
        }
        Ok(Self { scope, limit })
    }

    pub fn refresh(
        &self,
        rows: impl IntoIterator<Item = RefreshHistory>,
    ) -> Result<Vec<RefreshHistory>, CodecError> {
        self.recent(rows, |row| (&row.object, row.time.created, row.attempt_id))
    }

    pub fn gc(
        &self,
        rows: impl IntoIterator<Item = GcHistory>,
    ) -> Result<Vec<GcHistory>, CodecError> {
        self.recent(rows, |row| (&row.object, row.time.created, row.entry_id))
    }

    fn recent<T>(
        &self,
        rows: impl IntoIterator<Item = T>,
        fields: impl Fn(&T) -> (&HistoryObject, InstantValue, [u8; 16]),
    ) -> Result<Vec<T>, CodecError> {
        let mut recent = BTreeMap::new();
        for row in rows {
            let (object, created, id) = fields(&row);
            if !self.scope.matches(object)? {
                continue;
            }
            if recent.insert((created, id), row).is_some() {
                return Err(CodecError::Inconsistent);
            }
            if recent.len() > self.limit {
                let _ = recent.pop_first();
            }
        }
        let mut ids = BTreeSet::new();
        let result: Vec<_> = recent.into_values().rev().collect();
        for row in &result {
            if !ids.insert(fields(row).2) {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(result)
    }
}

/// Canonical dependency order: downstream logical name, its definition
/// revision, upstream logical name, then stable incarnation identities.
pub fn dependency_order(left: &DependencyHistory, right: &DependencyHistory) -> Ordering {
    fn name(object: &HistoryObject) -> (&str, &str, &str) {
        (
            &object.name.catalog,
            &object.name.schema,
            &object.name.table,
        )
    }
    fn identity(object: &HistoryObject) -> (&str, [u8; 16]) {
        (&object.catalog_incarnation, object.incarnation)
    }

    name(&left.downstream)
        .cmp(&name(&right.downstream))
        .then_with(|| {
            left.downstream_definition_revision
                .cmp(&right.downstream_definition_revision)
        })
        .then_with(|| name(&left.upstream).cmp(&name(&right.upstream)))
        .then_with(|| identity(&left.downstream).cmp(&identity(&right.downstream)))
        .then_with(|| identity(&left.upstream).cmp(&identity(&right.upstream)))
        .then_with(|| (left.kind as u8).cmp(&(right.kind as u8)))
}

/// Select the logical dependency graph from an already ordered authoritative
/// iterator, without materializing or truncating the graph. A noncanonical
/// order or repeated logical edge is an input error, not a new edge.
pub fn dependencies<'a>(
    scope: &'a HistoryScope,
    rows: impl IntoIterator<Item = &'a DependencyHistory> + 'a,
) -> impl Iterator<Item = Result<&'a DependencyHistory, CodecError>> + 'a {
    let mut previous: Option<&DependencyHistory> = None;
    rows.into_iter().filter_map(move |edge| {
        match scope.dependency(edge) {
            Err(error) => return Some(Err(error)),
            Ok(false) => return None,
            Ok(true) => {}
        }
        if previous.is_some_and(|last| dependency_order(last, edge) != Ordering::Less) {
            return Some(Err(CodecError::Inconsistent));
        }
        previous = Some(edge);
        Some(Ok(edge))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::acl::TableIdentity;
    use crate::source::materialization::history::{
        AttemptState, DependencyKind, GcDecision, GcState, HistoryFact, HistoryTime, RefreshKind,
        Trigger,
    };

    fn object(table: &str, incarnation: u8) -> HistoryObject {
        HistoryObject {
            name: TableIdentity {
                tenant: "tenant-a".into(),
                catalog: "lake".into(),
                schema: "raw".into(),
                table: table.into(),
            },
            catalog_incarnation: "catalog-1".into(),
            incarnation: [incarnation; 16],
        }
    }

    fn time(second: i64) -> HistoryTime {
        let instant = InstantValue {
            epoch_second: second,
            nano: 0,
        };
        HistoryTime {
            created: instant,
            updated: instant,
        }
    }

    fn refresh(object: HistoryObject, second: i64, id: u128) -> RefreshHistory {
        let value = HistoryFact::Refresh(RefreshHistory {
            attempt_id: id.to_be_bytes(),
            object,
            definition_revision: 9_007_199_254_740_993,
            kind: RefreshKind::Full,
            trigger: Trigger::Manual,
            state: AttemptState::Preparing,
            error_code: None,
            requesting: "bob".into(),
            definer: "alice".into(),
            time: time(second),
        });
        let HistoryFact::Refresh(decoded) = HistoryFact::decode(&value.encode().unwrap()).unwrap()
        else {
            unreachable!("fixture is a canonical refresh fact")
        };
        decoded
    }

    fn gc(object: HistoryObject, second: i64, id: u128) -> GcHistory {
        let value = HistoryFact::Gc(GcHistory {
            entry_id: id.to_be_bytes(),
            object,
            generation_id: [3; 16],
            decision: GcDecision::Retain,
            state: GcState::Applied,
            evidence: "retained".into(),
            time: time(second),
        });
        let HistoryFact::Gc(decoded) = HistoryFact::decode(&value.encode().unwrap()).unwrap()
        else {
            unreachable!("fixture is a canonical GC fact")
        };
        decoded
    }

    fn edge(upstream: HistoryObject, downstream: HistoryObject) -> DependencyHistory {
        let fact = HistoryFact::Dependency(DependencyHistory {
            upstream,
            downstream,
            downstream_definition_revision: 9_007_199_254_740_993,
            kind: DependencyKind::Direct,
        });
        let HistoryFact::Dependency(decoded) =
            HistoryFact::decode(&fact.encode().unwrap()).unwrap()
        else {
            unreachable!("fixture is a canonical dependency fact")
        };
        decoded
    }

    #[test]
    fn refresh_window_is_bounded_and_orders_exact_original_facts() {
        let scope = HistoryScope::tenant("tenant-a".into()).unwrap();
        let window = HistoryWindow::new(scope.clone(), MAX_HISTORY_ROWS).unwrap();
        let target = object("totals", 1);
        let rows = (1..=1001)
            .map(|id| refresh(target.clone(), 5, id))
            .collect::<Vec<_>>();
        let selected = window.refresh(rows).unwrap();
        assert_eq!(selected.len(), MAX_HISTORY_ROWS);
        assert_eq!(u128::from_be_bytes(selected[0].attempt_id), 1001);
        assert_eq!(u128::from_be_bytes(selected[999].attempt_id), 2);
        assert!(selected
            .iter()
            .all(|row| row.definition_revision == 9_007_199_254_740_993
                && row.state == AttemptState::Preparing));
        assert!(HistoryWindow::new(scope.clone(), MAX_HISTORY_ROWS + 1).is_err());
        assert!(HistoryWindow::new(scope, 0).is_err());
    }

    #[test]
    fn exact_scoped_identity_and_time_order_apply_to_refresh_and_gc() {
        let current = object("totals", 2);
        let previous = object("totals", 1);
        let window = HistoryWindow::new(HistoryScope::object(current.clone()).unwrap(), 5).unwrap();

        let rows = vec![
            refresh(current.clone(), 8, 1),
            refresh(previous.clone(), 12, 3),
            refresh(current.clone(), 9, 2),
        ];
        let refresh_rows = window.refresh(rows).unwrap();
        assert_eq!(
            refresh_rows
                .iter()
                .map(|row| u128::from_be_bytes(row.attempt_id))
                .collect::<Vec<_>>(),
            vec![2, 1]
        );

        let gc_rows = window
            .gc(vec![
                gc(current.clone(), 7, 1),
                gc(previous, 20, 4),
                gc(current.clone(), 11, 2),
                gc(current.clone(), 11, 3),
            ])
            .unwrap();
        assert_eq!(
            gc_rows
                .iter()
                .map(|row| u128::from_be_bytes(row.entry_id))
                .collect::<Vec<_>>(),
            vec![3, 2, 1]
        );
        assert!(gc_rows
            .iter()
            .all(|row| row.object == current && row.evidence == "retained"));
    }

    #[test]
    fn dependency_selection_preserves_both_logical_directions() {
        let current = object("totals", 2);
        let old = object("totals", 1);
        let scope = HistoryScope::object(current.clone()).unwrap();
        let input = edge(object("upstream", 3), current.clone());
        let output = edge(current, object("downstream", 4));
        let obsolete = edge(old, object("obsolete", 5));
        let unrelated = edge(object("other", 6), object("unrelated", 7));
        let mut facts = vec![input.clone(), output.clone(), obsolete, unrelated];
        facts.sort_by(dependency_order);
        let selected = dependencies(&scope, facts.iter())
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(selected.len(), 2);
        assert!(selected.contains(&&input));
        assert!(selected.contains(&&output));
        assert!(selected
            .windows(2)
            .all(|pair| dependency_order(pair[0], pair[1]) == Ordering::Less));
    }

    #[test]
    fn unexpected_tenant_and_repeated_history_identity_are_errors() {
        let window =
            HistoryWindow::new(HistoryScope::tenant("tenant-a".into()).unwrap(), 5).unwrap();
        let original = refresh(object("totals", 2), 9, 1);
        assert_eq!(
            window.refresh(vec![original.clone(), original]),
            Err(CodecError::Inconsistent)
        );

        let mut other = object("totals", 2);
        other.name.tenant = "tenant-b".into();
        assert_eq!(
            window.refresh(vec![refresh(other, 8, 2)]),
            Err(CodecError::Inconsistent)
        );
    }
}
