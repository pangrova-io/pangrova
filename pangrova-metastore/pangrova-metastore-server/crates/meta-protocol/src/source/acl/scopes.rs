//! One borrowed authorization index per validated role roster. It cannot outlive
//! its source records and never establishes an independent authority or expiry.
use super::{object_text, CodecError, CurrentAcl, TenantAuthority};
use std::collections::BTreeMap;

const SCOPES: [&str; 12] = [
    "SELECT",
    "INSERT",
    "ALTER",
    "DROP",
    "CREATE_TABLE",
    "CREATE_SCHEMA",
    "DROP_SCHEMA",
    "ALTER_SCHEMA",
    "RENAME_TABLE",
    "SHOW_SCHEMAS",
    "SHOW_TABLES",
    "SHOW_COLUMNS",
];

type Pattern<'a> = (Option<&'a str>, Option<&'a str>, Option<&'a str>);

pub struct ScopePrivileges<'a> {
    tenant: &'a TenantAuthority,
    entries: BTreeMap<Pattern<'a>, u16>,
}

fn pattern(value: Option<&str>) -> Option<&str> {
    value.filter(|name| *name != "*")
}

pub(super) fn privilege_bit(name: &str) -> Result<u16, CodecError> {
    SCOPES
        .iter()
        .position(|p| *p == name)
        .map(|i| 1 << i)
        .ok_or(CodecError::Kind)
}

pub(super) fn target(
    catalog: &str,
    schema: Option<&str>,
    table: Option<&str>,
) -> Result<(), CodecError> {
    object_text(catalog)?;
    if let Some(s) = schema {
        object_text(s)?;
    }
    if let Some(t) = table {
        object_text(t)?;
        if schema.is_none() {
            return Err(CodecError::Inconsistent);
        }
    }
    Ok(())
}

fn permitted(names: &[String], value: &str) -> bool {
    names.is_empty() || names.binary_search_by(|v| v.as_str().cmp(value)).is_ok()
}

pub(super) fn allowed(tenant: &TenantAuthority, catalog: &str, schema: Option<&str>) -> bool {
    permitted(&tenant.allowed_catalogs, catalog)
        && schema.is_none_or(|name| permitted(&tenant.allowed_schemas, name))
}

impl<'a> CurrentAcl<'a> {
    /// Validate the complete roster once, then index only namespace grants.
    pub fn scope_privileges(
        &self,
        principal: &str,
        tenant: &str,
    ) -> Result<ScopePrivileges<'a>, CodecError> {
        self.require_active(principal, tenant)?;
        let mut entries = BTreeMap::new();
        for grant in self.role_grants.iter().flat_map(|r| &r.grants) {
            if !grant.namespace_grant() {
                continue;
            }
            let bits = SCOPES
                .iter()
                .enumerate()
                .fold(0u16, |mask, (bit, privilege)| {
                    mask | (u16::from(grant.implies(privilege)) << bit)
                });
            if bits != 0 {
                let key = (
                    pattern(grant.catalog.as_deref()),
                    pattern(grant.schema.as_deref()),
                    pattern(grant.table.as_deref()),
                );
                *entries.entry(key).or_default() |= bits;
            }
        }
        Ok(ScopePrivileges {
            tenant: self.tenant,
            entries,
        })
    }
}

impl ScopePrivileges<'_> {
    /// A target lacking a schema or table can only match a wildcard at that level.
    pub fn require(
        &self,
        catalog: &str,
        schema: Option<&str>,
        table: Option<&str>,
        privilege: &str,
    ) -> Result<(), CodecError> {
        let bit = privilege_bit(privilege)?;
        target(catalog, schema, table)?;
        if !allowed(self.tenant, catalog, schema) {
            return Err(CodecError::Inconsistent);
        }
        for c in [Some(catalog), None] {
            for s in schema.into_iter().map(Some).chain([None]) {
                for t in table.into_iter().map(Some).chain([None]) {
                    if self
                        .entries
                        .get(&(c, s, t))
                        .is_some_and(|mask| mask & bit != 0)
                    {
                        return Ok(());
                    }
                }
            }
        }
        Err(CodecError::Inconsistent)
    }
}
