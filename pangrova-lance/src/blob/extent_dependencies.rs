//! Bounded accepted-pack reachability oracle for the existing append-only profile.
//! This is deliberately test/qualification-only: it does not choose the live pin
//! set, authorize a provider, enable a new profile, or authorize physical GC.
use super::extent_directory::{DependencyReference, Directory, Kind, PriorRow, Seal};
use super::member_page::{MemberPriorRef, PriorPage};
use super::member_root::Hash;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const MAX_PACK: usize = 1024 * 1024;
const MAX_PACKS: usize = 256;
const MAX_EDGES: usize = 65_536;

#[derive(Clone, Debug, PartialEq, Eq)]
struct AcceptedPack {
    // The original accepted exact provider receipt commitment; object_sha alone
    // is not a receipt or evidence of an independent storage version.
    receipt: Hash,
    seal: Seal,
}

enum Reference<'a> {
    Parent(Hash),
    Row(&'a PriorRow),
    Member(&'a MemberPriorRef),
}

#[derive(Clone, Copy)]
struct Budget {
    packs: usize,
    bytes: usize,
    edges: usize,
}

struct RetainedReceiptAudit {
    receipts: BTreeSet<Hash>,
    pack_reads: usize,
    read_bytes: usize,
    edges: usize,
}

enum Witness {
    Row(PriorRow),
    Member(MemberPriorRef),
}

struct VerifiedPack {
    accepted: AcceptedPack,
    directory: Directory,
    bytes: Vec<u8>,
}

fn hash(bytes: &[u8]) -> Hash {
    Sha256::digest(bytes).into()
}

fn compatible(child: &AcceptedPack, prior: &AcceptedPack) -> bool {
    let now = &child.seal.identity;
    let old = &prior.seal.identity;
    child.receipt != prior.receipt && old.scope == now.scope && old.field == now.field
        && old.version < now.version
}

fn retain_pending(pending: &mut VecDeque<AcceptedPack>, expected: &mut BTreeMap<Hash, Seal>,
        pack: AcceptedPack, max_packs: usize) -> Option<()> {
    if let Some(previous) = expected.get(&pack.receipt) {
        return (previous == &pack.seal).then_some(());
    }
    if expected.len() >= max_packs { return None; }
    expected.insert(pack.receipt, pack.seal.clone());
    pending.push_back(pack);
    Some(())
}

/// Caller supplies the original complete CURRENT + retained-pin root set. The
/// resolver must establish the exact original accepted ancestor receipt and
/// independently retained semantic/range authority from original metadata or
/// already available evidence; it must not perform additional unbudgeted I/O.
/// The open callback must respect its supplied remaining byte budget before any I/O.
///
/// Return positive retained receipt evidence only. None means unknown; even a
/// receipt absent from this bounded audit is not permitted for GC by this API.
fn audit_retained_receipts(roots: &[AcceptedPack], budget: Budget,
        mut open: impl FnMut(&AcceptedPack, usize)->Option<Vec<u8>>,
        mut resolve: impl FnMut(&AcceptedPack, Reference<'_>)->Option<AcceptedPack>)
        -> Option<RetainedReceiptAudit> {
    if roots.is_empty() || roots.len() > budget.packs || budget.packs == 0
        || budget.packs > MAX_PACKS || budget.bytes == 0 || budget.edges == 0
        || budget.edges > MAX_EDGES
        || budget.bytes > budget.packs.checked_mul(MAX_PACK)? {
        return None;
    }
    let scope = roots[0].seal.identity.scope;
    let field = roots[0].seal.identity.field;
    let mut pending = VecDeque::new();
    let mut expected = BTreeMap::new();
    for root in roots {
        if root.seal.identity.scope != scope || root.seal.identity.field != field { return None; }
        retain_pending(&mut pending, &mut expected, root.clone(), budget.packs)?;
    }
    let mut verified = BTreeMap::<Hash, VerifiedPack>::new();
    let mut witnesses = Vec::new();
    let mut charged = 0usize;
    let mut checked_edges = 0usize;
    while let Some(accepted) = pending.pop_front() {
        let remaining = budget.bytes.checked_sub(charged)?;
        let len = usize::try_from(accepted.seal.object_bytes).ok()?;
        if len == 0 || len > MAX_PACK || len > remaining { return None; }
        let bytes = open(&accepted, remaining)?;
        if bytes.len() != len || hash(&bytes) != accepted.seal.object_sha { return None; }
        charged = charged.checked_add(len)?;
        let index = bytes.get(..usize::try_from(accepted.seal.index_bytes).ok()?)?;
        let directory = Directory::verify(index, &accepted.seal)?;
        let mut resolved = Vec::new();
        let dependencies = directory.verify_dependencies(|kind, id| {
            let range = directory.range(kind, id)?;
            Some(bytes.get(usize::try_from(range.start).ok()?..usize::try_from(range.end).ok()?)?.to_vec())
        }, |reference| {
            if checked_edges >= budget.edges { return false; }
            checked_edges += 1;
            let result = match reference {
                DependencyReference::Row(row) => resolve(&accepted, Reference::Row(row)).filter(|old| {
                    compatible(&accepted, old) && old.receipt == row.receipt
                        && old.seal.identity.version == row.version && old.seal.identity.intent == row.intent
                }).map(|old| (old, Witness::Row(row.clone()))),
                DependencyReference::Member(member) => resolve(&accepted, Reference::Member(member)).filter(|old| {
                    compatible(&accepted, old) && old.receipt == member.receipt
                        && old.seal.identity.version == member.version && old.seal.identity.scope == member.scope
                }).map(|old| (old, Witness::Member(member.clone()))),
            };
            if let Some(result) = result {
                resolved.push(result);
                true
            } else {
                false
            }
        })?;
        if dependencies.rows.len() + dependencies.members.len() != resolved.len() { return None; }
        for (target, witness) in resolved {
            witnesses.push(witness);
            retain_pending(&mut pending, &mut expected, target, budget.packs)?;
        }
        // Original accepted parent is a separate exact receipt resolution, not a
        // guess from the content-only parent pack SHA. Append-only retained
        // provenance is intentionally conservative even if no row edge needs it.
        if let Some(parent_sha) = dependencies.parent_pack {
            if checked_edges >= budget.edges { return None; }
            checked_edges += 1;
            let parent = resolve(&accepted, Reference::Parent(parent_sha))?;
            let now = &accepted.seal.identity;
            let old = &parent.seal.identity;
            if !compatible(&accepted, &parent) || parent.seal.object_sha != parent_sha
                || old.version.checked_add(1)? != now.version || old.rows >= now.rows
                || old.members >= now.members || old.member_bytes >= now.member_bytes {
                return None;
            }
            retain_pending(&mut pending, &mut expected, parent, budget.packs)?;
        }
        if verified.insert(accepted.receipt, VerifiedPack { accepted, directory, bytes }).is_some() {
            return None;
        }
    }
    // Retained target bytes are actually checked after the complete bounded
    // graphs are verified; no child can be counted solely from a declared edge.
    for witness in witnesses {
        match witness {
            Witness::Row(row) => {
                let target = verified.get(&row.receipt)?;
                let mut entries = target.directory.entries.iter().filter(|entry| {
                    entry.kind != Kind::MemberPage && entry.offset == row.offset
                        && entry.len == row.len && entry.first == row.first && entry.rows == row.rows
                        && entry.sha == row.sha && entry.proof == row.proof
                });
                let entry = entries.next()?;
                if entries.next().is_some() || (entry.kind == Kind::RowLeaf && row.semantic != row.proof) {
                    return None;
                }
            },
            Witness::Member(member) => {
                let target = verified.get(&member.receipt)?;
                let entry = target.directory.entries.iter().find(|entry| entry.kind == Kind::MemberPage
                    && entry.id == member.page && entry.offset == member.offset
                    && entry.len == member.bytes && entry.sha == member.page_sha)?;
                let start = usize::try_from(entry.offset).ok()?;
                let end = start.checked_add(usize::try_from(entry.len).ok()?)?;
                let page = PriorPage::reopen(target.accepted.receipt, entry.offset,
                    target.bytes.get(start..end)?, target.accepted.seal.identity.scope,
                    target.accepted.seal.identity.version, target.accepted.seal.identity.intent,
                    entry.id, entry.sha)?;
                if !page.verifies_prior(&member) { return None; }
            },
        }
    }
    Some(RetainedReceiptAudit {
        receipts: verified.keys().copied().collect(),
        pack_reads: verified.len(),
        read_bytes: charged,
        edges: checked_edges,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::extent_directory::{self as directory, Entry, Identity, Payload, Peak, RowLeaf};
    use super::super::hierarchical_extent::{Child, Extent};
    use super::super::member_page::{self, Link, Plan};
    use super::super::member_root::{self, Member};

    struct Fixture {
        accepted: Vec<AcceptedPack>,
        bytes: BTreeMap<Hash, Vec<u8>>,
        original_pages: Vec<PriorPage>,
        first_row: PriorRow,
    }

    struct PackInput<'a> {
        scope: Hash,
        field: u32,
        version: u64,
        intent: Hash,
        rows: u64,
        members: u64,
        parent: Option<Hash>,
        link: &'a Link,
        pages: &'a [Vec<u8>],
        prior: Option<PriorRow>,
        old: &'a [PriorPage],
    }

    fn build_pack(input: PackInput<'_>) -> (AcceptedPack, Vec<u8>) {
        let PackInput { scope, field, version, intent, rows, members, parent,
            link, pages, prior, old } = input;
        let first = prior.as_ref().map_or(0, |p| p.rows);
        let leaf = RowLeaf { scope, field, version, first, facts: vec![None; (rows-first) as usize] };
        let proof = leaf.semantic().unwrap();
        let raw = leaf.encode().unwrap();
        let leaf_entry = Entry { kind: Kind::RowLeaf, id: 0, first, rows: rows-first,
            offset: 0, len: raw.len() as u32, sha: hash(&raw), proof };
        let mut inputs = Vec::new();
        if let Some(p) = &prior { inputs.push(Peak { first:p.first, rows:p.rows, digest:p.semantic }); }
        inputs.push(Peak { first, rows: rows-first, digest: proof });
        let peaks = directory::frontier_from_leaves(field, rows, &inputs).unwrap();
        let identity = Identity { scope, field, version, intent, rows, members, member_bytes: members*64,
            row_root: directory::semantic_row_root(field, rows, &peaks).unwrap(),
            member_root: member_root::commitment_for(scope, version, intent, members, members*64,
                link.root_digest().unwrap()).unwrap(), parent_pack: parent };
        let mut children = Vec::new();
        if let Some(p) = &prior {
            children.push(Child { first:p.first, rows:p.rows, version:p.version, bytes:u64::from(p.len),
                receipt:p.binding(scope, field), content:p.sha, proof:p.proof });
        }
        children.push(Child { first, rows:rows-first, version, bytes:u64::from(leaf_entry.len),
            receipt:directory::local_row_binding(&identity, &leaf_entry).unwrap(),
            content:leaf_entry.sha, proof });
        let node = Extent { scope, field, version, level:1, first:0, rows, children }.encode().unwrap();
        let mut payloads = vec![Payload { kind:Kind::RowLeaf, id:0, first, rows:rows-first, bytes:raw, proof },
            Payload { kind:Kind::RowNode, id:0, first:0, rows, proof:hash(&node), bytes:node }];
        for (index, bytes) in pages.iter().enumerate() {
            payloads.push(Payload { kind:Kind::MemberPage, id:index as u16, first:0, rows:0,
                bytes:bytes.clone(), proof:hash(bytes) });
        }
        let priors = prior.clone().into_iter().collect();
        let (bytes, seal) = directory::build(identity, peaks, 0, link, &payloads, priors,
            |edge| prior.as_ref() == Some(edge),
            |edge| old.iter().filter(|page| page.verifies_prior(edge)).count() == 1).unwrap();
        let accepted = AcceptedPack { receipt:hash(&version.to_be_bytes()), seal };
        (accepted, bytes)
    }

    fn retain_pages(accepted: &AcceptedPack, bytes: &[u8]) -> Vec<PriorPage> {
        let d = Directory::verify(&bytes[..accepted.seal.index_bytes as usize], &accepted.seal).unwrap();
        d.entries.iter().filter(|entry| entry.kind == Kind::MemberPage).map(|entry| {
            let end = entry.offset as usize + entry.len as usize;
            PriorPage::reopen(accepted.receipt, entry.offset, &bytes[entry.offset as usize..end],
                d.identity.scope, d.identity.version, d.identity.intent, entry.id, entry.sha).unwrap()
        }).collect()
    }

    fn fixture() -> Fixture {
        let scope = hash(b"source scope");
        let v1 = hash(b"legacy intent");
        let v2 = hash(b"first extent intent");
        let v3 = hash(b"second extent intent");
        let v4 = hash(b"third extent intent");
        let make = |version, intent| Member { relative_path:format!("data/{version}.lance"), role:3,
            created_version:version, created_intent:intent, size:64, receipt:hash(&version.to_be_bytes()) };
        let (mut plan, base) = Plan::from_verified_legacy(scope, 2, v2, MAX_PACK, &[make(1, v1)]).unwrap();
        let root = plan.insert(Some(base), &make(2, v2), &[]).unwrap();
        let (pages, root) = plan.finalize(&root).unwrap();
        let (first, first_bytes) = build_pack(PackInput { scope, field:7, version:2, intent:v2,
            rows:256, members:2, parent:None, link:&root, pages:&pages, prior:None, old:&[] });
        let d = Directory::verify(&first_bytes[..first.seal.index_bytes as usize], &first.seal).unwrap();
        let e = d.entries.iter().find(|e| e.kind == Kind::RowLeaf).unwrap();
        let first_row = PriorRow { receipt:first.receipt, version:2, intent:v2, offset:e.offset, len:e.len,
            first:0, rows:256, sha:e.sha, proof:e.proof, semantic:e.proof };
        let mut old = retain_pages(&first, &first_bytes);
        let root = member_page::retain(&root, &old, first.receipt, scope, 2, v2).unwrap();
        let mut plan = Plan::new(scope, 3, v3, MAX_PACK).unwrap();
        let root = plan.insert(Some(root), &make(3, v3), &old).unwrap();
        let (pages, root) = plan.finalize(&root).unwrap();
        let (second, second_bytes) = build_pack(PackInput { scope, field:7, version:3, intent:v3,
            rows:257, members:3, parent:Some(first.seal.object_sha), link:&root, pages:&pages,
            prior:Some(first_row.clone()), old:&old });
        old.extend(retain_pages(&second, &second_bytes));
        let root = member_page::retain(&root, &old, second.receipt, scope, 3, v3).unwrap();
        let mut plan = Plan::new(scope, 4, v4, MAX_PACK).unwrap();
        let root = plan.insert(Some(root), &make(4, v4), &old).unwrap();
        let (pages, root) = plan.finalize(&root).unwrap();
        let (third, third_bytes) = build_pack(PackInput { scope, field:7, version:4, intent:v4,
            rows:258, members:4, parent:Some(second.seal.object_sha), link:&root, pages:&pages,
            prior:Some(first_row.clone()), old:&old });
        let bytes = [(first.receipt,first_bytes),(second.receipt,second_bytes),(third.receipt,third_bytes)]
            .into_iter().collect();
        Fixture { accepted:vec![first,second,third], bytes, original_pages:old, first_row }
    }

    fn resolve(fixture: &Fixture, child: &AcceptedPack, reference: Reference<'_>) -> Option<AcceptedPack> {
        fixture.accepted.iter().find(|old| match &reference {
            Reference::Parent(sha) => old.seal.object_sha == *sha
                && old.seal.identity.version.checked_add(1) == Some(child.seal.identity.version),
            Reference::Row(row) => **row == fixture.first_row && old.receipt == row.receipt,
            Reference::Member(member) => old.receipt == member.receipt
                && fixture.original_pages.iter().any(|p|p.verifies_prior(member)),
        }).cloned()
    }

    #[test]
    fn append_only_current_root_retains_exact_all_ancestor_receipts_even_after_pin_release() {
        let f = fixture();
        let current = f.accepted[2].clone();
        let roots = vec![current.clone(), f.accepted[0].clone()];
        let budget = Budget { packs:16, bytes:16*MAX_PACK, edges:2048 };
        let mut requests = Vec::new();
        let mut open = |pack:&AcceptedPack, remaining:usize| {
            requests.push(pack.receipt);
            let bytes=f.bytes.get(&pack.receipt)?;
            (bytes.len()<=remaining).then(||bytes.clone())
        };
        let pinned = audit_retained_receipts(&roots,budget,&mut open, |child,reference|resolve(&f,child,reference)).unwrap();
        let expected=f.accepted.iter().map(|p|p.receipt).collect::<BTreeSet<_>>();
        assert_eq!(pinned.receipts, expected);
        assert_eq!(pinned.pack_reads, 3);
        assert_eq!(pinned.read_bytes, f.bytes.values().map(Vec::len).sum::<usize>());
        assert!(pinned.edges >= 4);
        let released = audit_retained_receipts(&[current],budget,&mut open,
            |child,reference|resolve(&f,child,reference)).unwrap();
        assert_eq!(released.receipts, expected);
        assert_eq!(requests.len(), 6);
    }

    #[test]
    fn bounded_knowledge_failure_never_reports_absence_and_content_alias_is_not_receipt_dedupe() {
        let f=fixture();
        let root=f.accepted[2].clone();
        let budget=Budget { packs:16, bytes:16*MAX_PACK, edges:2048 };
        let open=|pack:&AcceptedPack, remaining:usize| {
            let bytes=f.bytes.get(&pack.receipt)?;
            (bytes.len()<=remaining).then(||bytes.clone())
        };
        assert!(audit_retained_receipts(&[root.clone()],budget,open,|_,_|None).is_none());
        assert!(audit_retained_receipts(&[root.clone()],Budget { packs:2, bytes:2*MAX_PACK,
            edges:2048 },open,|child,reference|resolve(&f,child,reference)).is_none());
        assert!(audit_retained_receipts(&[root.clone()],Budget { edges:1,..budget },open,
            |child,reference|resolve(&f,child,reference)).is_none());
        assert!(audit_retained_receipts(&[root.clone()],Budget { bytes:1,..budget },
            |_,_|panic!("must preflight declared exact object length"),|_,_|None).is_none());
        assert!(audit_retained_receipts(&[root.clone()],budget,|pack,remaining| {
            let mut bytes=open(pack,remaining)?; bytes[0]^=1;Some(bytes)
        },|child,reference|resolve(&f,child,reference)).is_none());
        assert!(audit_retained_receipts(&[root.clone()],budget,open,|child,reference| {
            match reference {
                Reference::Parent(sha)=>resolve(&f,child,Reference::Parent(sha)),
                Reference::Row(row)=>{
                    let mut foreign=resolve(&f,child,Reference::Row(row))?;
                    foreign.receipt=hash(b"wrong physical receipt");Some(foreign)
                },
                Reference::Member(member)=>resolve(&f,child,Reference::Member(member))
            }
        }).is_none());
        let alias=AcceptedPack { receipt:hash(b"different original physical version of equal bytes"),
            seal:f.accepted[0].seal.clone() };
        let retained=audit_retained_receipts(&[root,alias.clone()],budget,|pack,remaining| {
            if pack.receipt==alias.receipt {
                let bytes=f.bytes.get(&f.accepted[0].receipt)?;
                return (bytes.len()<=remaining).then(||bytes.clone())
            }
            open(pack,remaining)
        },|child,reference|resolve(&f,child,reference)).unwrap();
        assert_eq!(retained.receipts.len(),4);
        assert!(retained.receipts.contains(&alias.receipt) && retained.receipts.contains(&f.accepted[0].receipt));
    }
}
