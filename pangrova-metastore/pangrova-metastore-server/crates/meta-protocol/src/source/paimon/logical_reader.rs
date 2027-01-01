//! One approved logical split per native bucket. Indexes select the original immutable publication
//! slots; the verified Worker computes the same grouped member binding from the actual SDK splits.
use super::Hash;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

const MAX: usize = 16;
pub type Members = Vec<(u32, Hash)>;

pub fn decode(input: &mut &[u8], binding: &Hash) -> Option<(Vec<u16>, Members)> {
    let count = u16::from_be_bytes(input.split_off(..2)?.try_into().ok()?);
    if !(1..=MAX).contains(&usize::from(count)) { return None; }
    let mut check = Sha256::new();
    check.update(b"PANGROVA-PAIMON-LOGICAL-MEMBERS-V1\0");
    check.update(u32::from(count).to_be_bytes());
    let mut groups = Vec::with_capacity(usize::from(count));
    let mut members = Vec::new();
    let mut seen = BTreeSet::new();
    for _ in 0..count {
        let n = u16::from_be_bytes(input.split_off(..2)?.try_into().ok()?);
        if n == 0 || usize::from(n) > MAX-members.len() { return None; }
        groups.push(n);
        check.update(u32::from(n).to_be_bytes());
        for _ in 0..n {
            let ordinal = u32::from_be_bytes(input.split_off(..4)?.try_into().ok()?);
            let member: Hash = input.split_off(..32)?.try_into().ok()?;
            if ordinal==u32::MAX || !seen.insert(ordinal) || member==[0;32] { return None; }
            check.update(member);
            members.push((ordinal,member));
        }
    }
    let actual:Hash=check.finalize().into();
    (actual==*binding).then_some((groups,members))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn source(groups: &[&[(u32, u8)]]) -> (Vec<u8>,Hash) {
        let mut out=(groups.len() as u16).to_be_bytes().to_vec();
        let mut hash=Sha256::new();
        hash.update(b"PANGROVA-PAIMON-LOGICAL-MEMBERS-V1\0");hash.update((groups.len() as u32).to_be_bytes());
        for group in groups {
            hash.update((group.len() as u32).to_be_bytes());out.extend((group.len() as u16).to_be_bytes());
            for &(ordinal,tag) in *group {out.extend(ordinal.to_be_bytes());out.extend([tag;32]);hash.update([tag;32]);}
        }
        (out,hash.finalize().into())
    }
    #[test]
    fn preserves_bucket_boundaries_and_refuses_missing_or_duplicate_original_members() {
        let (original,binding)=source(&[&[(8,1),(3,2)],&[(4,3)]]);
        let mut wire=original.clone();wire.push(137);
        let mut input=wire.as_slice();
        let (sizes,members)=decode(&mut input,&binding).unwrap();
        assert_eq!(sizes,[2,1]);assert_eq!(members.iter().map(|x|x.0).collect::<Vec<_>>(),[8,3,4]);
        assert_eq!(input,&[137]);
        let (regrouped,_)=source(&[&[(8,1)],&[(3,2),(4,3)]]);
        assert!(decode(&mut regrouped.as_slice(),&binding).is_none());
        for bad in [&[&[(3,1),(3,2)][..]][..],&[&[][..]],&[&[(u32::MAX,7)][..]],&[&[(1,0)][..]]] {
            let (bytes,h)=source(bad);assert!(decode(&mut bytes.as_slice(),&h).is_none());
        }
        assert!(decode(&mut &original[..original.len()-1],&binding).is_none());
    }
}
