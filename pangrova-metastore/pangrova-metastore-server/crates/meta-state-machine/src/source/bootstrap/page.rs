//! Original source initialization while the selected root scope is
//! Provisioning. Same current root actor, pending route and shared operation
//! receipt are owned by the caller's sole ApplyCore. This module accepts
//! only independently signed exact original typed rows; no generic KV.
use meta_protocol::{
    root::scope::ScopeRecoveryPending,
    source::bootstrap::import::{
        source_bootstrap_import_progress_key, SourceBootstrapImportPage,
        SourceBootstrapImportProgress, MAX_SOURCE_BOOTSTRAP_PAGE_BYTES,
        MAX_SOURCE_BOOTSTRAP_PAGE_ROWS,
    },
    source::bootstrap::receipt::source_bootstrap_receipt_key,
    source::budget::{source_domain_budget_key, SourceDomainBudget},
    source::policy::{source_scope_policy_key, SourceScopePolicy},
    storage::PersistedLogId,
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

pub struct SourceBootstrapPageAdmission {
    selected: Vec<(Family, Vec<u8>, Option<Vec<u8>>)>,
    writes: Vec<(Vec<u8>, Vec<u8>)>,
    pub progress: SourceBootstrapImportProgress,
}
impl SourceBootstrapPageAdmission {
    pub fn is_new(&self) -> bool {
        !self.writes.is_empty()
    }
    pub fn append_to(self, batch: &mut AtomicBatch) -> io::Result<()> {
        for (family, key, raw) in self.selected {
            batch.compare(family, &key, raw.as_deref()).map_err(err)?;
        }
        for (key, raw) in self.writes {
            batch.put(Family::State, &key, &raw).map_err(err)?;
        }
        Ok(())
    }
}

/// The actual original root pending producer calls this with exact selected
/// current pending/actor/group proof, after original shared operation gate.
/// This function never promotes the scope or returns a serving grant.
pub fn prepare_source_bootstrap_page(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    applied: PersistedLogId,
    policy: &SourceScopePolicy,
    pending: &ScopeRecoveryPending,
    page: &SourceBootstrapImportPage,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<SourceBootstrapPageAdmission> {
    if generation == 0 || !previous.at_or_before(applied) || previous.index >= applied.index {
        return Err(err("invalid source bootstrap apply position"));
    }
    page.verify(pending, policy, previous, provider)
        .map_err(err)?;
    if page.ordinal >= policy.initial_authority.pages {
        return Err(err("source import page exceeds exact signed page count"));
    }
    let mut selected = Vec::new();
    let policy_key = source_scope_policy_key(generation).map_err(err)?;
    let policy_raw =
        read_only_primary(view, &policy_key)?.ok_or_else(|| err("source policy unavailable"))?;
    let (policy_rev, current_policy) = SourceScopePolicy::decode(&policy_raw).map_err(err)?;
    if policy_rev > previous.index || &current_policy != policy {
        return Err(err("source bootstrap policy mismatch"));
    }
    selected.push((Family::Auxiliary, policy_key.clone(), None));
    selected.push((Family::State, policy_key, Some(policy_raw)));
    let config_key =
        meta_protocol::source::qualification::catalog_config_qualification_key(generation)
            .map_err(err)?;
    let config_raw = read_only_primary(view, &config_key)?
        .ok_or_else(|| err("independent catalog config qualification absent"))?;
    let (config_rev, config) =
        meta_protocol::source::qualification::InstallCatalogConfigQualification::decode(
            &config_raw,
        )
        .map_err(err)?;
    if config_rev > previous.index {
        return Err(err("future catalog config qualification"));
    }
    config.verify(policy, provider).map_err(err)?;
    selected.push((Family::Auxiliary, config_key.clone(), None));
    selected.push((Family::State, config_key, Some(config_raw)));
    let receipt_key = source_bootstrap_receipt_key(generation).map_err(err)?;
    let receipt_raw = read_only_primary(view, &receipt_key)?;
    let progress_key = source_bootstrap_import_progress_key(generation).map_err(err)?;
    let progress_raw = read_only_primary(view, &progress_key)?;
    let budget_key = source_domain_budget_key(generation).map_err(err)?;
    let budget_raw =
        read_only_primary(view, &budget_key)?.ok_or_else(|| err("source domain budget absent"))?;
    let (budget_rev, budget) = SourceDomainBudget::decode(&budget_raw).map_err(err)?;
    if budget_rev > previous.index
        || budget.max_records != policy.maximum_records
        || budget.max_bytes != policy.maximum_bytes
        || budget.max_catalog_records != policy.catalog_baseline_max_records
        || budget.max_catalog_bytes != policy.catalog_baseline_max_bytes
    {
        return Err(err("source import budget differs from committed policy"));
    }
    let current_progress = if let Some(raw) = progress_raw.as_ref() {
        let (revision, progress) = SourceBootstrapImportProgress::decode(raw).map_err(err)?;
        progress.require_current(pending, policy).map_err(err)?;
        if revision > previous.index
            || progress.records != budget.used_records
            || progress.bytes != budget.used_bytes
        {
            return Err(err(
                "source import progress differs from exact selected occupancy",
            ));
        }
        Some(progress)
    } else {
        if budget.used_records != 0
            || budget.used_bytes != 0
            || budget.used_catalog_records != 0
            || budget.used_catalog_bytes != 0
        {
            return Err(err("source import without original zero occupancy"));
        }
        None
    };
    selected.push((Family::Auxiliary, receipt_key.clone(), None));
    selected.push((Family::State, receipt_key, receipt_raw.clone()));
    selected.push((Family::Auxiliary, budget_key.clone(), None));
    selected.push((Family::State, budget_key.clone(), Some(budget_raw)));
    selected.push((Family::Auxiliary, progress_key.clone(), None));
    selected.push((Family::State, progress_key.clone(), progress_raw));
    let page_sha = page.commitment().map_err(err)?;
    if let Some(progress) = &current_progress {
        if page.ordinal.checked_add(1) == Some(progress.next_ordinal)
            && page_sha == progress.last_page_sha256
        {
            // The original shared receipt has already been checked by the root
            // owner. Reconsidering the very last exact page never repeats mutation.
            return Ok(SourceBootstrapPageAdmission {
                selected,
                writes: Vec::new(),
                progress: progress.clone(),
            });
        }
    }
    if receipt_raw.is_some() {
        return Err(err("original source import already positively sealed"));
    }
    if page.ordinal != current_progress.as_ref().map_or(0, |p| p.next_ordinal) {
        return Err(err("source import page is not the exact next ordinal"));
    }
    if page.rows.is_empty() || page.rows.len() > MAX_SOURCE_BOOTSTRAP_PAGE_ROWS {
        return Err(err("source import page capacity"));
    }
    let mut writes = Vec::with_capacity(page.rows.len() + 2);
    let mut deltas = Vec::with_capacity(page.rows.len());
    let mut last = current_progress
        .as_ref()
        .map_or_else(Vec::new, |p| p.last_relative_key.clone());
    let mut selected_bytes = 0usize;
    for cell in &page.rows {
        if let meta_protocol::source::bootstrap::import::SourceBootstrapCell::Catalog(c) = cell {
            use meta_protocol::source::catalog::CatalogCell;
            let d =
                match c {
                    CatalogCell::Current(v) | CatalogCell::Revision(v) => v,
                    CatalogCell::ConfigTransfer(_) => return Err(err(
                        "initial source bootstrap cannot contain live catalog provider transfer",
                    )),
                };
            policy
                .catalog_config_provider
                .require_descriptor(d)
                .map_err(err)?;
        }
        let (key, raw) = cell
            .encode_selected(generation, applied.index)
            .map_err(err)?;
        let relative = key
            .get(9..)
            .ok_or_else(|| err("invalid canonical source import key"))?;
        if last.as_slice() >= relative {
            return Err(err("source import relative key order or duplicate"));
        }
        let a = &policy.initial_authority;
        if key.len() > usize::try_from(a.max_key_bytes).map_err(err)?
            || raw.len() > usize::try_from(a.max_value_bytes).map_err(err)?
        {
            return Err(err(
                "source import exceeds exact original signed physical row bounds",
            ));
        }
        let size = key
            .len()
            .checked_add(raw.len())
            .ok_or_else(|| err("source import row size overflow"))?;
        selected_bytes = selected_bytes
            .checked_add(size)
            .ok_or_else(|| err("source import bytes overflow"))?;
        if selected_bytes > MAX_SOURCE_BOOTSTRAP_PAGE_BYTES {
            return Err(err("source import page bytes exceeded"));
        }
        if read_only_primary(view, &key)?.is_some() {
            return Err(err("source import canonical key already exists"));
        }
        selected.push((Family::State, key.clone(), None));
        selected.push((Family::Auxiliary, key.clone(), None));
        last = relative.to_vec();
        deltas.push((
            None,
            Some(u64::try_from(size).map_err(err)?),
            cell.is_current_catalog(),
        ));
        writes.push((key, raw));
    }
    let next = budget
        .apply(&deltas)
        .map_err(err)?
        .ok_or_else(|| err("source import domain capacity exhausted"))?;
    let remaining_pages = u64::from(
        policy
            .initial_authority
            .pages
            .checked_sub(
                page.ordinal
                    .checked_add(1)
                    .ok_or_else(|| err("source page ordinal overflow"))?,
            )
            .ok_or_else(|| err("source page count exceeded"))?,
    );
    let remaining_rows = policy
        .initial_authority
        .records
        .checked_sub(next.used_records)
        .ok_or_else(|| err("source signed row count exceeded"))?;
    if remaining_rows < remaining_pages
        || remaining_rows
            > remaining_pages
                .checked_mul(MAX_SOURCE_BOOTSTRAP_PAGE_ROWS as u64)
                .ok_or_else(|| err("source page capacity overflow"))?
        || (remaining_pages == 0 && next.used_bytes != policy.initial_authority.bytes)
    {
        return Err(err(
            "source import cannot close exact signed remaining pages/rows/bytes",
        ));
    }
    if next.used_records > policy.initial_authority.records
        || next.used_bytes > policy.initial_authority.bytes
    {
        return Err(err(
            "source import exceeds signed initial authority count/bytes",
        ));
    }
    let progress = SourceBootstrapImportProgress {
        pending_sha256: SourceBootstrapImportProgress::pending_sha256(pending).map_err(err)?,
        policy_sha256: page.policy_sha256,
        next_ordinal: page
            .ordinal
            .checked_add(1)
            .ok_or_else(|| err("source import ordinal exhausted"))?,
        records: next.used_records,
        bytes: next.used_bytes,
        last_relative_key: last,
        last_page_sha256: page_sha,
    };
    progress.require_current(pending, policy).map_err(err)?;
    writes.push((budget_key, next.encode(applied.index).map_err(err)?));
    writes.push((progress_key, progress.encode(applied.index).map_err(err)?));
    Ok(SourceBootstrapPageAdmission {
        selected,
        writes,
        progress,
    })
}
fn read_only_primary(view: &ReadView<'_>, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
    if view.read(Family::Auxiliary, key).map_err(err)?.is_some() {
        return Err(err("source bootstrap canonical primary in wrong family"));
    }
    view.read(Family::State, key).map_err(err)
}

#[cfg(test)]
mod restart_qualification {
    use super::*;
    use meta_protocol::{
        command::InstantValue,
        source::acl::AclCell,
        source::bootstrap::receipt::{
            SourceBootstrapEvidence, SourceBootstrapReceipt, VerifiedSourceBootstrap,
        },
        source::policy::SourceScopePolicy,
    };
    use meta_storage::{BatchLimits, CommitOutcome, GroupDb, GroupDirectory, StorageIdentity};
    // Real Ed25519 signatures over the original typed model golden bodies,
    // generated with the public RFC8032 test-only key (not a deployed signer).
    const POLICY:&str=concat!(
  "0041000000000000000001000000000000000002000002860100000000000002000000000000800000000000000000001000",
  "0000000000002000000000000800000122222222222222222222222222222222222222222222222222222222222222220f00",
  "15707269766174652f736f757263652d6672616d657301444444444444444444444444444444444444444444444444444444",
  "44444444440016707269766174652f636174616c6f672d636f6e666967030303030303030303030303030303030303030303",
  "0303030303030303030303040404040404040404040404040404040404040404040404040404040404040421fe31dfa154a2",
  "61626bf854046fd2271b7bed4b6abe45aa58877ef47f9721b921fe31dfa154a261626bf854046fd2271b7bed4b6abe45aa58",
  "877ef47f9721b9010606060606060606060606060606060606060606060606060606060606060606005a707269766174652f",
  "696d706f72742f666978747572652f3835663863383233313431316466323534316634393663383130623563646137643433",
  "37333561383731366638306365623137306331656236333331653162362e70620048666978747572652d3835663863383233",
  "3134313164663235343166343936633831306235636461376434333733356138373136663830636562313730633165623633",
  "33316531623600000000000008c185f8c8231411df2541f496c810b5cda7d43735a8716f80ceb170c1eb6331e1b657ccc30f",
  "4fb04c9dfb1b9dff29a2433f1f66794aebc7be1a67929db9c8b09de309090909090909090909090909090909090909090909",
  "09090909090909090909000000000000000900000000000008920000000000000005000000000000005700000000000001f4",
  "00000000000001000000000000010000000000011b17fc043c8e28aacb84299917d577856b6bb045552f8e7ef14b849511e8",
  "e21c",
);
    const PAGE:&str=concat!(
  "00d80035000000000000000000400000000000000002000000a0000c746573742d636c757374657200010100257379737465",
  "6d2f73656375726974792d736f757263652d7075626c69636174696f6e2f7631000000000000000100000000000000020000",
  "0000000000010000000000000001000000000000000100000000000000020000000000000001000000000000000100000000",
  "000000010a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0ac07a19ae4a767205a205b696caea",
  "5b8209ef30b4460417f00866f967614f9e977d0ae8bdd31d111282bba894f118f4afdbc915af8a9fee07187209da0809a756",
  "010606060606060606060606060606060606060606060606060606060606060606005a707269766174652f696d706f72742f",
  "666978747572652f383566386338323331343131646632353431663439366338313062356364613764343337333561383731",
  "366638306365623137306331656236333331653162362e70620048666978747572652d383566386338323331343131646632",
  "3534316634393663383130623563646137643433373335613837313666383063656231373063316562363333316531623600",
  "000000000008c185f8c8231411df2541f496c810b5cda7d43735a8716f80ceb170c1eb6331e1b657ccc30f4fb04c9dfb1b9d",
  "ff29a2433f1f66794aebc7be1a67929db9c8b09de30909090909090909090909090909090909090909090909090909090909",
  "090909000000000000000900000000000008920000000000000005000000000000005700000000000001f400000000000001",
  "00000000000001000000000001000000000009010000005200270000000000000000010000000000000000010000001a0200",
  "0874656e616e742d610005616c69636500067772697465726adac4c770e47471c6d84ed33a16786180790fda985342c0404a",
  "0a835ff21b880100000041002700000000000000000100000000000000000100000009060000000000000005939b18988c7f",
  "e6d7417587c622e6fa918ee7382c7b2203be5d317ad174ac3bb0010000004a00270000000000000000010000000000000000",
  "0100000012030005616c69636500010006777269746572fccf50f6047a0e6a1ae3e37bf9c7c98dc227bda366d96f386eb9d4",
  "94bac14e48010000008800270000000000000000010000000000000000010000005004000677726974657200010000000000",
  "0000010006494e5345525400055441424c450100046c616b650100037261770100066576656e74730001000100056f776e65",
  "7200000000000000010000000000cde1e47028c8adf9ec4ab84ac473f2f32631ab290b45ba144c5eda368f56aa7b01000000",
  "4300270000000000000000010000000000000000010000000b0500000000000000010000f385a5b90ff5dc682e4c11f37a47",
  "20590e15f6c4b2b743d00bab8b80971075a0010000005300270000000000000000010000000000000000010000001b010008",
  "74656e616e742d6101000100046c616b650001000372617742ebd3674a6fd59b80d032aec15dbc845735643cfcc3b776fc73",
  "8e4aa810c89b040000005b002e000000000000000001000000000000000001000000230484bbc17b03085be7e4c04321563a",
  "9ebf38430770cde2ad802d402fce766722d70000811c0fd7a366e5fd18bab542d88c9ac190e15d199f0c885a3d8cf6e0ea27",
  "5a3906000001f40032000000000000000001000000000000000001000001bc0100046c616b6500056c616e6365000b636174",
  "616c6f672d696e6302020100000000000000010001000874656e616e742d610100056c616e63650000000103030201444444",
  "444444444444444444444444444444444444444444444444444444444400e0707269766174652f636174616c6f672d636f6e",
  "6669672f36663032316630323638643564643064346532383661643532303266353733333566326138636335363837303463",
  "3466373836356339373837393434336566382f32643530636132323136326666326661646631306436323461613834323239",
  "3737373163666333306266666633353263633238353230303535363863633035632f312f3037303730373037303730373037",
  "3037303730373037303730373037303730373037303730373037303730373037303730373037303730373037303730373037",
  "2e6a736f6e000e636f6e6669672d76657273696f6e000000000000002a070707070707070707070707070707070707070707",
  "0707070707070707070707080808080808080808080808080808080808080808080808080808080808080809090909090909",
  "09090909090909090909090909090909090909090909090909330b7b6d271bafa0f0e432e140a56a5ee8a21e8ceb60341144",
  "fe3461d2b70fbd06000001f40032000000000000000001000000000000000001000001bc0200046c616b6500056c616e6365",
  "000b636174616c6f672d696e6302020100000000000000010001000874656e616e742d610100056c616e6365000000010303",
  "0201444444444444444444444444444444444444444444444444444444444444444400e0707269766174652f636174616c6f",
  "672d636f6e6669672f3666303231663032363864356464306434653238366164353230326635373333356632613863633536",
  "38373034633466373836356339373837393434336566382f3264353063613232313632666632666164663130643632346161",
  "38343232393737373163666333306266666633353263633238353230303535363863633035632f312f303730373037303730",
  "3730373037303730373037303730373037303730373037303730373037303730373037303730373037303730373037303730",
  "37303730372e6a736f6e000e636f6e6669672d76657273696f6e000000000000002a07070707070707070707070707070707",
  "0707070707070707070707070707070708080808080808080808080808080808080808080808080808080808080808080909",
  "090909090909090909090909090909090909090909090909090909090909f1814b5aae04fa7d409487dae9322a390ac0f989",
  "f5b188d120f2d33071449012d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511ae836c793cb65",
  "1c18c4cdcad9c171ec80407b76116a40b99973f9935a1b2617660bc1f1cf11ad8f3349b4ac3defa7838b4f435cef3ac2fa71",
  "1493883debd3a309",
);
    const COMPLETE:&str=concat!(
  "00d80035000000000000000000400000000000000002000000a0000c746573742d636c757374657200010100257379737465",
  "6d2f73656375726974792d736f757263652d7075626c69636174696f6e2f7631000000000000000100000000000000020000",
  "0000000000010000000000000001000000000000000100000000000000020000000000000001000000000000000100000000",
  "000000010a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0ac07a19ae4a767205a205b696caea",
  "5b8209ef30b4460417f00866f967614f9e9700000000000000010000000000000001000000000000000a7d0ae8bdd31d1112",
  "82bba894f118f4afdbc915af8a9fee07187209da0809a7560106060606060606060606060606060606060606060606060606",
  "06060606060606005a707269766174652f696d706f72742f666978747572652f383566386338323331343131646632353431",
  "663439366338313062356364613764343337333561383731366638306365623137306331656236333331653162362e706200",
  "48666978747572652d3835663863383233313431316466323534316634393663383130623563646137643433373335613837",
  "313666383063656231373063316562363333316531623600000000000008c185f8c8231411df2541f496c810b5cda7d43735",
  "a8716f80ceb170c1eb6331e1b657ccc30f4fb04c9dfb1b9dff29a2433f1f66794aebc7be1a67929db9c8b09de30909090909",
  "0909090909090909090909090909090909090909090909090909090000000000000009000000000000089200000000000000",
  "05000000000000005700000000000001f40000000000000100000000000001000000000001d75a980182b10ab7d54bfed3c9",
  "64073a0ee172f3daa62325af021a68f707511acf79ae7be39943ac07983ab2ea66d00c274cd88d9c5504a587adc9076ca1b1",
  "e811b717bb9834da3a5476a89f730b3fc8a63c9d6fcc85c28c034255a960959309",
);

    const CONFIG:&str=concat!(
  "0041000000000000000001000000000000000003000002f0047d0ae8bdd31d111282bba894f118f4afdbc915af8a9fee0718",
  "7209da0809a7560d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0000000000000002d75a98",
  "0182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a0245002770616e67726f76612d696e646570656e64",
  "656e742d726f6c652d616363657074616e63652d7631001c4d4554415f434154414c4f475f434f4e4649475f50524f564944",
  "4552002865656565656565656565656565656565656565656565656565656565656565656565656565656565000766697874",
  "757265000c6c696e75782d7838365f3634000234390001310040303130313031303130313031303130313031303130313031",
  "3031303130313031303130313031303130313031303130313031303130313031303130313031303100403032303230323032",
  "3032303230323032303230323032303230323032303230323032303230323032303230323032303230323032303230323032",
  "3032303230320040303330333033303330333033303330333033303330333033303330333033303330333033303330333033",
  "3033303330333033303330333033303330333033303300403034303430343034303430343034303430343034303430343034",
  "3034303430343034303430343034303430343034303430343034303430343034303430343034000c666978747572652d726f",
  "6c65004030393039303930393039303930393039303930393039303930393039303930393039303930393039303930393039",
  "3039303930393039303930393039303930390000000100584d4554415f434154414c4f475f434f4e4649475f5631373a3966",
  "3039363761376464653364363135616465663735643865633232363364363639613061303662313537313539326634386461",
  "303333306133653835383365fc0031819c759220228102abf5ea9d65b35a6ab33daa1186daf844672b18fcb3155667d52a33",
  "162883957f8f3ec18f769d2d81adc260e10795aa858efb585d02d7ff97b57c8bc79cade02493b4abb4f8b11d6de40444bf20",
  "4581b58c730aeeda",
);

    fn decode(s: &str) -> Vec<u8> {
        s.as_bytes()
            .chunks_exact(2)
            .map(|b| u8::from_str_radix(std::str::from_utf8(b).unwrap(), 16).unwrap())
            .collect()
    }
    #[test]
    fn signed_original_initial_roster_same_after_two_independent_physical_generations_and_reopen() {
        let (_, policy) = SourceScopePolicy::decode(&decode(POLICY)).unwrap();
        let page = SourceBootstrapImportPage::decode(&decode(PAGE)).unwrap();
        let evidence = SourceBootstrapEvidence::decode(&decode(COMPLETE)).unwrap();
        let config =
            meta_protocol::source::qualification::InstallCatalogConfigQualification::decode(
                &decode(CONFIG),
            )
            .unwrap()
            .1;
        let pending = &page.pending;
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let id = |index| PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        };
        let clock = InstantValue {
            epoch_second: 2,
            nano: 0,
        };
        let root = std::env::temp_dir().join(format!(
            "meta-source-bootstrap-restart-{}",
            std::process::id()
        ));
        let mut dir = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dir.mode(0o700);
        }
        dir.create(&root).unwrap();
        let root = std::fs::canonicalize(root).unwrap();
        let limits = BatchLimits::new(2048, 16 * 1024, 2 * 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let mut receipts = Vec::new();
        for generation in [7, 19] {
            let name = format!("db-{generation}");
            let path = GroupDirectory::new(&root, std::ffi::OsStr::new(&name)).unwrap();
            let identity =
                StorageIdentity::new(b"test-source-bootstrap", b"test-format", 128).unwrap();
            let db = GroupDb::create_new(&path, &identity, limits).unwrap();
            let mut b = AtomicBatch::new(limits);
            b.put(
                Family::State,
                &source_scope_policy_key(generation).unwrap(),
                &policy.encode(2).unwrap(),
            )
            .unwrap();
            b.put(
                Family::State,
                &source_domain_budget_key(generation).unwrap(),
                &policy.domain_budget().unwrap().encode(2).unwrap(),
            )
            .unwrap();
            assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
            {
                let view = db.read_view().unwrap();
                assert!(crate::source::activation::prepare_source_bootstrap_receipt(
                    &view,
                    generation,
                    id(10),
                    id(11),
                    clock,
                    &policy,
                    pending,
                    &evidence,
                    &provider
                )
                .is_err());
                assert!(prepare_source_bootstrap_page(
                    &view,
                    generation,
                    id(9),
                    id(10),
                    &policy,
                    pending,
                    &page,
                    &provider
                )
                .is_err());
                config.verify(&policy, &provider).unwrap();
                let mut b = AtomicBatch::new(limits);
                b.put(
                    Family::State,
                    &meta_protocol::source::qualification::catalog_config_qualification_key(
                        generation,
                    )
                    .unwrap(),
                    &config.encode(3).unwrap(),
                )
                .unwrap();
                drop(view);
                assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
                let view = db.read_view().unwrap();
                let mut wrong = page.clone();
                wrong.signature[0] ^= 1;
                assert!(prepare_source_bootstrap_page(
                    &view,
                    generation,
                    id(9),
                    id(10),
                    &policy,
                    pending,
                    &wrong,
                    &provider
                )
                .is_err());
                let plan = prepare_source_bootstrap_page(
                    &view,
                    generation,
                    id(9),
                    id(10),
                    &policy,
                    pending,
                    &page,
                    &provider,
                )
                .unwrap();
                assert_eq!(plan.progress.records, policy.initial_authority.records);
                let mut b = AtomicBatch::new(limits);
                plan.append_to(&mut b).unwrap();
                drop(view);
                assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
            }
            // The complete selected tenant roster is positive original signed material.
            // Physical loss, cross-tenant substitution, and unmatched active custody
            // must not be treated as a new empty SQL session population.
            {
                use meta_protocol::source::session::{
                    sql_roster_principal_commitment, sql_tenant_roster_key, SqlActiveMember,
                    SqlSessionCell, SqlTenantRoster,
                };
                let key = sql_tenant_roster_key(generation, "tenant-a").unwrap();
                let raw = db
                    .read_view()
                    .unwrap()
                    .read(Family::State, &key)
                    .unwrap()
                    .unwrap();
                assert!(
                    matches!(SqlSessionCell::decode(&raw).unwrap().1,SqlSessionCell::TenantRoster(r) if r.require_tenant("tenant-a").is_ok() && r.active.is_empty())
                );
                let foreign =
                    SqlSessionCell::TenantRoster(SqlTenantRoster::empty("tenant-b").unwrap())
                        .encode(10)
                        .unwrap();
                let unknown = SqlSessionCell::TenantRoster(SqlTenantRoster {
                    active: vec![SqlActiveMember {
                        principal_sha256: sql_roster_principal_commitment("alice").unwrap(),
                        session_id: [23; 16],
                        expires_at: InstantValue {
                            epoch_second: 20,
                            nano: 0,
                        },
                    }],
                    ..SqlTenantRoster::empty("tenant-a").unwrap()
                })
                .encode(10)
                .unwrap();
                for replacement in [None, Some(foreign), Some(unknown)] {
                    let mut b = AtomicBatch::new(limits);
                    match replacement {
                        Some(ref cell) => b.put(Family::State, &key, cell).unwrap(),
                        None => b.delete(Family::State, &key).unwrap(),
                    };
                    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
                    {
                        let view = db.read_view().unwrap();
                        assert!(crate::source::activation::prepare_source_bootstrap_receipt(
                            &view,
                            generation,
                            id(10),
                            id(11),
                            clock,
                            &policy,
                            pending,
                            &evidence,
                            &provider
                        )
                        .is_err());
                    }
                    let mut b = AtomicBatch::new(limits);
                    b.put(Family::State, &key, &raw).unwrap();
                    assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
                }
            }
            drop(db);
            let db = GroupDb::open_existing(&path, &identity, limits).unwrap();
            {
                let view = db.read_view().unwrap();
                let exact = prepare_source_bootstrap_page(
                    &view,
                    generation,
                    id(10),
                    id(11),
                    &policy,
                    pending,
                    &page,
                    &provider,
                )
                .unwrap();
                assert!(exact.writes.is_empty());
                let completed = crate::source::activation::prepare_source_bootstrap_receipt(
                    &view,
                    generation,
                    id(10),
                    id(11),
                    clock,
                    &policy,
                    pending,
                    &evidence,
                    &provider,
                )
                .unwrap();
                receipts.push(completed.receipt.encode().unwrap());
                let mut b = AtomicBatch::new(limits);
                completed.append_to(&mut b).unwrap();
                drop(view);
                assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
            }
            drop(db);
            let db = GroupDb::open_existing(&path, &identity, limits).unwrap();
            {
                let view = db.read_view().unwrap();
                let raw = view
                    .read(
                        Family::State,
                        &source_bootstrap_receipt_key(generation).unwrap(),
                    )
                    .unwrap()
                    .unwrap();
                let receipt = SourceBootstrapReceipt::decode(&raw).unwrap();
                let proof =
                    VerifiedSourceBootstrap::qualify(receipt, pending, &policy, id(11), &provider)
                        .unwrap();
                let plan = crate::source::activation::prepare_source_scope_activation(
                    &view,
                    generation,
                    id(11),
                    clock,
                    &policy,
                    pending,
                    &proof,
                    &provider,
                )
                .unwrap();
                let mut b = AtomicBatch::new(limits);
                plan.compare_selected(&mut b).unwrap();
                // Test-only idempotent physical write forces native CAS evaluation;
                // real root promotion owns its own same-batch directory mutations.
                b.put(
                    Family::State,
                    &source_scope_policy_key(generation).unwrap(),
                    &policy.encode(2).unwrap(),
                )
                .unwrap();
                drop(view);
                assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
                // Same receipt, same physical byte occupancy, altered original ACL
                // logical revision must deny activation despite valid original signature.
                let changed = AclCell::AuthorizationRevision(6);
                let mut b = AtomicBatch::new(limits);
                b.put(
                    Family::State,
                    &changed.identity().key(generation).unwrap(),
                    &changed.encode(12).unwrap(),
                )
                .unwrap();
                assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
                let view = db.read_view().unwrap();
                assert!(crate::source::activation::prepare_source_scope_activation(
                    &view,
                    generation,
                    id(12),
                    clock,
                    &policy,
                    pending,
                    &proof,
                    &provider
                )
                .is_err());
            }
            drop(db);
        }
        assert_eq!(receipts[0], receipts[1]);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn correctly_signed_and_charged_foreign_empty_roster_cannot_complete_activation() {
        use meta_protocol::{
            source::bootstrap::import::SourceBootstrapCell,
            source::policy::InitialSourceRoster,
            source::session::{SqlSessionCell, SqlTenantRoster},
        };
        use sha2::{Digest, Sha256};
        let mut policy = SourceScopePolicy::decode(&decode(POLICY)).unwrap().1;
        let mut page = SourceBootstrapImportPage::decode(&decode(PAGE)).unwrap();
        page.rows
            .push(SourceBootstrapCell::Session(SqlSessionCell::TenantRoster(
                SqlTenantRoster::empty("tenant-b").unwrap(),
            )));
        page.rows
            .sort_by_key(|r| r.encode_selected(1, 1).unwrap().0);
        let mut roster = InitialSourceRoster::new();
        let (mut max_key, mut max_value) = (0, 0);
        let mut manifest = b"PANGROVA-CONTROLLED-ORIGINAL-SOURCE-FIXTURE-V17\0".to_vec();
        manifest.extend((page.rows.len() as u64).to_be_bytes());
        for row in &page.rows {
            let (key, raw) = row.encode_selected(1, 1).unwrap();
            let relative = &key[9..];
            roster.observe(relative, &raw).unwrap();
            max_key = max_key.max(key.len());
            max_value = max_value.max(raw.len());
            manifest.extend((relative.len() as u32).to_be_bytes());
            manifest.extend(relative);
            manifest.extend((raw.len() as u32).to_be_bytes());
            manifest.extend(raw);
        }
        let (hash, records, bytes) = roster.finish();
        let sha: [u8; 32] = Sha256::digest(&manifest).into();
        let hex = sha.iter().map(|b| format!("{b:02x}")).collect::<String>();
        let a = &mut policy.initial_authority;
        a.semantic_roster_sha256 = hash;
        a.records = records;
        a.bytes = bytes;
        a.max_key_bytes = max_key as u64;
        a.max_value_bytes = max_value as u64;
        a.exact_manifest.object_key = format!("private/import/fixture/{hex}.pb");
        a.exact_manifest.version_id = format!("fixture-{hex}");
        a.exact_manifest.size_bytes = i64::try_from(manifest.len()).unwrap();
        a.exact_manifest.content_sha256 = sha;
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let key=rustls::pki_types::PrivateKeyDer::Pkcs8(rustls::pki_types::PrivatePkcs8KeyDer::from(decode("302e020100300506032b6570042204209d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60")));
        let signing = provider
            .key_provider
            .load_private_key(key)
            .unwrap()
            .choose_scheme(&[rustls::SignatureScheme::ED25519])
            .unwrap();
        page.verified_original_authority = policy.initial_authority.clone();
        page.policy_sha256 = policy.commitment().unwrap();
        page.signature = signing
            .sign(&page.canonical_signed_body().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let mut evidence = SourceBootstrapEvidence::decode(&decode(COMPLETE)).unwrap();
        evidence.policy_sha256 = page.policy_sha256;
        evidence.verified_original_authority = page.verified_original_authority.clone();
        evidence.signature = signing
            .sign(&evidence.canonical_signed_body().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let mut config =
            meta_protocol::source::qualification::InstallCatalogConfigQualification::decode(
                &decode(CONFIG),
            )
            .unwrap()
            .1;
        config.scope_policy_sha256 = page.policy_sha256;
        config.verify(&policy, &provider).unwrap();
        let pending = &page.pending;
        let id = |index| PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        };
        page.verify(pending, &policy, id(10), &provider).unwrap();
        evidence
            .verify(pending, &policy, id(10), &provider)
            .unwrap();
        let root = std::env::temp_dir().join(format!(
            "meta-source-bootstrap-orphan-roster-{}",
            std::process::id()
        ));
        let mut dir = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dir.mode(0o700);
        }
        dir.create(&root).unwrap();
        let root = std::fs::canonicalize(root).unwrap();
        let limits = BatchLimits::new(2048, 16 * 1024, 2 * 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let path = GroupDirectory::new(&root, std::ffi::OsStr::new("db")).unwrap();
        let identity = StorageIdentity::new(b"test-source-orphan", b"test-format", 128).unwrap();
        let generation = 7;
        let db = GroupDb::create_new(&path, &identity, limits).unwrap();
        let mut batch = AtomicBatch::new(limits);
        batch
            .put(
                Family::State,
                &source_scope_policy_key(generation).unwrap(),
                &policy.encode(2).unwrap(),
            )
            .unwrap();
        batch
            .put(
                Family::State,
                &source_domain_budget_key(generation).unwrap(),
                &policy.domain_budget().unwrap().encode(2).unwrap(),
            )
            .unwrap();
        batch
            .put(
                Family::State,
                &meta_protocol::source::qualification::catalog_config_qualification_key(generation)
                    .unwrap(),
                &config.encode(3).unwrap(),
            )
            .unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        {
            let view = db.read_view().unwrap();
            let admission = prepare_source_bootstrap_page(
                &view,
                generation,
                id(9),
                id(10),
                &policy,
                pending,
                &page,
                &provider,
            )
            .unwrap();
            assert_eq!(admission.progress.records, records);
            let mut b = AtomicBatch::new(limits);
            admission.append_to(&mut b).unwrap();
            drop(view);
            assert_eq!(db.commit(b).unwrap(), CommitOutcome::Applied);
        }
        {
            let view = db.read_view().unwrap();
            let result = crate::source::activation::prepare_source_bootstrap_receipt(
                &view,
                generation,
                id(10),
                id(11),
                InstantValue {
                    epoch_second: 2,
                    nano: 0,
                },
                &policy,
                pending,
                &evidence,
                &provider,
            );
            let error = result
                .err()
                .expect("otherwise canonical signed foreign roster must not qualify");
            assert!(
                error
                    .to_string()
                    .contains("source tenant/SQL session roster set mismatch"),
                "{error}"
            );
            assert!(view
                .read(
                    Family::State,
                    &source_bootstrap_receipt_key(generation).unwrap()
                )
                .unwrap()
                .is_none());
        }
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// Root pending command31/inner2. Caller owns same selected current mTLS
/// RootActorEnrollment/process and shared original operation gate; append
/// this exact plan to that sole batch, never invoke outside Provisioning.
pub struct CatalogConfigQualificationAdmission {
    selected: Vec<(Family, Vec<u8>, Option<Vec<u8>>)>,
    new: Option<(Vec<u8>, Vec<u8>)>,
    pub acceptance_sha256: [u8; 32],
}
impl CatalogConfigQualificationAdmission {
    pub fn is_new(&self) -> bool {
        self.new.is_some()
    }
    pub fn append_to(self, batch: &mut AtomicBatch) -> io::Result<()> {
        for (family, key, raw) in self.selected {
            batch.compare(family, &key, raw.as_deref()).map_err(err)?;
        }
        if let Some((key, raw)) = self.new {
            batch.put(Family::State, &key, &raw).map_err(err)?;
        }
        Ok(())
    }
}
pub fn prepare_catalog_config_qualification(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    applied: PersistedLogId,
    policy: &SourceScopePolicy,
    pending: &ScopeRecoveryPending,
    command: &meta_protocol::source::publication::SourceAuthorityCommand,
    administrator: &meta_protocol::root::directory::RootActorEnrollment,
    administrator_revision: u64,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<CatalogConfigQualificationAdmission> {
    use meta_protocol::{
        root::directory::{RootActorRole, ROOT_DIRECTORY_SCOPE},
        source::publication::SourceIntent,
        source::qualification::{
            catalog_config_qualification_key, InstallCatalogConfigQualification,
        },
    };
    let SourceIntent::QualifyCatalogConfig(intent) = &command.intent else {
        return Err(err("not catalog config qualification"));
    };
    command.validate().map_err(err)?;
    if generation == 0
        || !previous.at_or_before(applied)
        || previous.index >= applied.index
        || command.route != pending.route
        || !administrator.active
        || administrator.role != RootActorRole::Administrator
        || administrator.cluster_incarnation != pending.route.cluster_incarnation
        || !administrator
            .allowed_scopes
            .contains(&ROOT_DIRECTORY_SCOPE.to_vec())
        || administrator.certificate_sha256 != intent.administrator_certificate_sha256
        || administrator_revision != intent.administrator_enrollment_revision
        || administrator_revision > previous.index
    {
        return Err(err(
            "catalog config qualifier administrator/pending mismatch",
        ));
    }
    let acceptance = intent.verify(policy, provider).map_err(err)?;
    let policy_key = source_scope_policy_key(generation).map_err(err)?;
    let policy_raw =
        read_only_primary(view, &policy_key)?.ok_or_else(|| err("source policy unavailable"))?;
    let (revision, actual) = SourceScopePolicy::decode(&policy_raw).map_err(err)?;
    if revision > previous.index || &actual != policy {
        return Err(err("catalog config qualifier policy mismatch"));
    }
    let key = catalog_config_qualification_key(generation).map_err(err)?;
    let raw = read_only_primary(view, &key)?;
    let new = if let Some(raw) = &raw {
        let (rev, current) = InstallCatalogConfigQualification::decode(raw).map_err(err)?;
        if rev > previous.index || current != *intent {
            return Err(err(
                "different catalog config qualification already selected",
            ));
        }
        None
    } else {
        Some((key.clone(), intent.encode(applied.index).map_err(err)?))
    };
    let selected = vec![
        (Family::State, policy_key.clone(), Some(policy_raw)),
        (Family::Auxiliary, policy_key, None),
        (Family::State, key.clone(), raw),
        (Family::Auxiliary, key, None),
    ];
    Ok(CatalogConfigQualificationAdmission {
        selected,
        new,
        acceptance_sha256: acceptance,
    })
}
