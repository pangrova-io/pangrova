// SPDX-License-Identifier: Apache-2.0
//! Source-side positive namespace enrollment. Reading or witnessing never issues a write.
use super::*;
use meta_protocol::managed::origin::fresh::{FreshOwners, FreshRecord, FreshWitness};
use meta_protocol::source::catalog::{self, CatalogCell};
struct SelectedCatalog(CatalogCell);
impl crate::source::table::TableCell for SelectedCatalog {
    fn key_at(&self, g: u64) -> Result<Vec<u8>, meta_protocol::storage::CodecError> {
        self.0.key(g)
    }
    fn value_at(&self, r: u64) -> Result<Vec<u8>, meta_protocol::storage::CodecError> {
        self.0.encode(r)
    }
    fn decode_at(raw: &[u8], _: PersistedLogId) -> io::Result<(u64, Self)> {
        let (r, c) = CatalogCell::decode(raw).map_err(err)?;
        Ok((r, Self(c)))
    }
}
pub(super) fn current_owners(s: &mut Selected<'_, '_>, owners: &FreshOwners) -> io::Result<bool> {
    let mut found = std::collections::BTreeSet::new();
    let mut valid = true;
    // The finite scan applies only at fresh initial adoption. No detached cursor, guess
    // about another implied physical owner, or partial prefix constitutes a complete roster.
    let limit = 64;
    let prefix = catalog::catalog_current_prefix(s.generation).map_err(err)?;
    let done=s.table_range::<SelectedCatalog>(&prefix,limit,|s,p|{
        for (_,c) in p.rows {
            let SelectedCatalog(CatalogCell::Current(c))=c else{return Err(err("unexpected original catalog inventory item"));};
            if !matches!(c.native_format_owner,Some(meta_protocol::managed::format::ManagedNativeAuthority::InternalMetaManaged{..})) {continue;}
            let Some(owner)=owners.owners.iter().find(|o|o.catalog==c.name) else{valid=false;continue;};
            if !owner.matches_catalog(&c) || !found.insert(c.name.clone())
                || s.catalog(catalog::catalog_revision_key(s.generation,&c.name,&c.incarnation,c.revision).map_err(err)?)?!=Some(CatalogCell::Revision(c)){
                valid=false;
            }
        }
        Ok(())
    })?;
    Ok(valid && done && found.len() == owners.owners.len() && !s.exhausted)
}
impl Transition<'_> {
    pub(super) fn witness_fresh_native(
        &mut self,
        s: &mut Selected<'_, '_>,
        i: &InstallNativeProofPolicy,
        w: &FreshWitness,
    ) -> Result<Mutation, PlanError> {
        let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
        let key = published::native_fresh_origin_key(s.generation).map_err(err)?;
        let Some(origin) = stored(s)? else {
            return Err(conflict());
        };
        w.require_observation(&origin).map_err(|_| conflict())?;
        if s.get(key.clone())?.is_some()
            || origin
                .witnessed_at
                .is_none_or(|at| at.index >= self.applied.index || !at.at_or_before(self.applied))
            || s.exhausted
        {
            return Err(conflict());
        }
        let cell = SourceCell::NativeFreshOrigin(Box::new(FreshRecord {
            witness: w.clone(),
            at: self.applied,
        }));
        Ok(Mutation {
            changes: vec![Change::Put(
                key,
                cell.encode(self.applied.index).map_err(err)?,
            )],
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: self.cmd.operation_id.clone(),
                intent_sha256: self.cmd.intent_sha256,
                absolute_deadline: self.cmd.absolute_deadline,
                applied_revision: self.applied.index,
                outcome: SourceOutcome::NativeOriginInspection(
                    i.inspection_operation()
                        .map_err(err)?
                        .ok_or_else(conflict)?,
                ),
            },
        })
    }
}

/// No bootstrap row, byte-witness, first-write grant or object absence can install
/// an authority. Require the exact administrator, two original signers, independent
/// live semantic witness and complete source roster before the first local name exists.
pub(super) fn authorize_install(
    s: &mut Selected<'_, '_>,
    i: &InstallNativeProofPolicy,
    target: &MetaScopeRoute,
    now: InstantValue,
    crypto: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let Action::Initial { origin } = &i.action else {
        return Ok(None);
    };
    let Some(obs) = stored(s)? else {
        return Ok(None);
    };
    let Some((r, SourceCell::NativeFreshOrigin(f))) =
        s.table_cell::<SourceCell>(published::native_fresh_origin_key(s.generation).map_err(err)?)?
    else {
        return Ok(None);
    };
    if obs.valid_through <= now
        || obs.original.read_original_plan() != Some(origin)
        || obs.original.qualification != i.qualification
        || obs.original.administrator_certificate_sha256 != i.administrator_certificate_sha256
        || obs.original.administrator_enrollment_revision != i.administrator_enrollment_revision
        || r != f.at.index
        || !f.at.at_or_before(s.applied)
        || f.witness.require_observation(&obs).is_err()
        || !verify_reserved(s, &obs.original, target, now, crypto)?
        || !current_owners(s, &f.witness.sources)?
    {
        return Ok(None);
    }
    Ok((!s.exhausted).then_some(SourceAuthorization {
        expires_at: Some(obs.valid_through),
    }))
}
impl Transition<'_> {
    pub(in crate::source::apply) fn install_fresh_native(
        &mut self,
        s: &mut Selected<'_, '_>,
        i: &InstallNativeProofPolicy,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let g = s.generation;
        let cut = self.applied;
        if authorize_install(s, i, &cmd.route, cmd.observed_at, self.provider)?.is_none() {
            return Err(PlanError::Denied);
        }
        if let Some(replay) = self.admit_ddl(s)? {
            return Ok(replay);
        }
        let Action::Initial { origin } = &i.action else {
            return Err(PlanError::Denied);
        };
        let ck = published::native_global_name_custody_key(g).map_err(err)?;
        let pk = meta_protocol::managed::policy::native_proof_policy_key(g).map_err(err)?;
        if s.get(ck.clone())?.is_some()
            || s.get(pk.clone())?.is_some()
            || self.format_domain.native_identity_highwater != 0
            || self.format_domain.reserved_native_bytes != 0
            || s.exhausted
        {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
        }
        let domain =
            meta_protocol::managed::names::NativeNameDomain::from_policy(&i.qualification.body)
                .map_err(err)?;
        let published = meta_protocol::managed::names::NativeNameRoot::empty();
        let custody_root_sha256 = published.commitment(&domain).map_err(err)?;
        let row = SourceCell::NativeNameCustody(Box::new(
            meta_protocol::managed::names::NativeNameCustody {
                active_reservation:None,last_promotion:None,confirmed_scope:Vec::new(),
                domain,
                original_origin: origin.original.clone(),
                published,
                active: None,
                changed_at: cut,
            },
        ));
        Ok(Mutation {
            changes: vec![
                Change::Put(ck, row.encode(cut.index).map_err(err)?),
                Change::Put(pk, i.qualification.encode(cut.index).map_err(err)?),
            ],
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: cut.index,
                outcome: SourceOutcome::NativeProofPolicyQualified {
                    policy_sha256: i.qualification.body.commitment().map_err(err)?,
                    exclusive_namespace_sha256: i.qualification.body.exclusive_namespace_sha256,
                    custody_root_sha256,
                },
            },
        })
    }
}
