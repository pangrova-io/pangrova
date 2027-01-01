// SPDX-License-Identifier: Apache-2.0
//! A physical ANN reader is not the generation writer, a generated-column reader or a retention job.
pub mod generated;
pub mod text;
use super::*;
use crate::managed::iceberg::{IcebergSnapshot, ManagedTableTarget};
use crate::source::session::SqlOwner;

pub const MAX_READS: usize = 64;
const MAX_SQL: usize = 16384;

/// The first independent read contract is deliberately narrow: one original vector TopK,
/// one exact three-part table, one physical vector column, no filters, joins or request overrides.
/// Other SQL can use the ordinary planner, not this admission.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Request {
    pub text_reader: bool,
    pub owner: DdlExecutionOwner,
    pub subject: SqlOwner,
    pub acceptance: Hash,
    pub authorization: u64,
    pub table: ManagedTableTarget,
    pub catalog_revision: u64,
    pub snapshot: IcebergSnapshot,
    pub index: [u8; 16],
    pub generation: u32,
    pub roster: Hash,
    pub column: String,
    pub sql: String,
}
impl Request {
    pub fn task_shape(&self) -> Result<Hash> {
        if self.text_reader {return Ok(text::parse(&self.sql,&self.table,&self.column)?.seal());}
        let (metric, k, vector) = exact_topk(&self.sql, &self.table, &self.column)?;
        let mut out = b"PANGROVA-ANN-ORIGINAL-QUERY-V1\0".to_vec();
        out.push(metric);
        out.extend(k.to_be_bytes());
        out.extend(((vector.len() / 4) as u16).to_be_bytes());
        out.extend(vector);
        Ok(sha256(&out))
    }
    pub fn fingerprint(&self) -> Hash {
        let mut v = (self.sql.len() as u32).to_be_bytes().to_vec();
        v.extend(self.sql.as_bytes());
        sha256(&v)
    }
    pub fn shape(&self) -> Result<(u8, u16)> {
        if self.text_reader {let s=text::parse(&self.sql,&self.table,&self.column)?;return Ok((if s.vector_column.is_some(){4}else{3},s.k));}
        parse_topk(&self.sql, &self.table, &self.column)
    }
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.subject.tenant != self.table.tenant
            || self.index == [0; 16]
            || self.generation > i32::MAX as u32
            || [self.acceptance, self.roster, self.snapshot.head_sha256].contains(&[0; 32])
            || [
                self.authorization,
                self.catalog_revision,
                self.snapshot.head_revision,
                self.snapshot.snapshot_id,
            ]
            .iter()
            .any(|v| *v == 0 || *v > i64::MAX as u64)
        {
            return Err(CodecError::Bounds);
        }
        self.shape()?;
        self.owner.append(p)?;
        self.subject.append(p)?;
        p.extend(self.acceptance);
        p.extend(self.authorization.to_be_bytes());
        self.table.append(p)?;
        p.extend(self.catalog_revision.to_be_bytes());
        p.extend(self.snapshot.head_revision.to_be_bytes());
        p.extend(self.snapshot.snapshot_id.to_be_bytes());
        p.extend(self.snapshot.head_sha256);
        p.extend(self.index);
        p.extend(self.generation.to_be_bytes());
        p.extend(self.roster);
        text(p, &self.column)?;
        framed(p, self.sql.as_bytes())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Self::read_for(r,false)
    }
    pub(super) fn read_for(r:&mut Cursor<'_>,text_reader:bool)->Result<Self>{
        Ok(Self {
            text_reader,
            owner: DdlExecutionOwner::read(r)?,
            subject: SqlOwner::read(r)?,
            acceptance: digest(r)?,
            authorization: r.u64()?,
            table: ManagedTableTarget::read(r)?,
            catalog_revision: r.u64()?,
            snapshot: IcebergSnapshot {
                head_revision: r.u64()?,
                snapshot_id: r.u64()?,
                head_sha256: digest(r)?,
            },
            index: r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            generation: r.u32()?,
            roster: digest(r)?,
            column: string(r)?,
            sql: String::from_utf8(read_frame(r, MAX_SQL)?).map_err(|_| CodecError::Utf8)?,
        })
    }
    pub fn canonical(&self) -> Result<Vec<u8>> {
        let mut p = vec![];
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn key(&self, g: u64, reverse: bool) -> Result<Vec<u8>> {
        if !reverse {
            let mut p = execution_prefix(g, &self.owner.execution_id,self.text_reader)?;
            p.extend(self.index);
            p.extend(self.generation.to_be_bytes());
            return Ok(p);
        }
        let mut p = index_prefix(g, &self.subject.tenant, &self.index, self.generation,self.text_reader)?;
        text(&mut p, &self.owner.execution_id)?;
        Ok(p)
    }
}
fn prefix_kind(g: u64, kind: u8) -> Result<Vec<u8>> {
    let mut p = generation_prefix(g)?;
    p.extend([crate::source::indexing::build::TAG, kind]);
    framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    Ok(p)
}
pub fn prefix_by_execution(g: u64, q: &str) -> Result<Vec<u8>> {
    execution_prefix(g,q,false)
}
pub fn execution_prefix(g:u64,q:&str,text_read:bool)->Result<Vec<u8>>{
    let mut p=prefix_kind(g,if text_read{10}else{6})?;
    text(&mut p, q)?;
    Ok(p)
}
pub fn prefix_by_index(g: u64, t: &str, i: &[u8; 16], n: u32) -> Result<Vec<u8>> {
    index_prefix(g,t,i,n,false)
}
pub fn index_prefix(g:u64,t:&str,i:&[u8;16],n:u32,text_read:bool)->Result<Vec<u8>>{
    let mut p=prefix_kind(g,if text_read{11}else{7})?;
    text(&mut p, t)?;
    p.extend(i);
    p.extend(n.to_be_bytes());
    Ok(p)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Hold {
    pub request: Request,
    pub issued: u64,
    pub published: u64,
    pub native_manifest: Hash,
    pub reports: Hash,
    pub at: crate::command::InstantValue,
}
impl Hold {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<()> {
        if self.issued == 0
            || self.published <= self.issued
            || self.published > i64::MAX as u64
            || [self.native_manifest, self.reports].contains(&[0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        self.request.append(p)?;
        p.extend(self.issued.to_be_bytes());
        p.extend(self.published.to_be_bytes());
        p.extend(self.native_manifest);
        p.extend(self.reports);
        self.at.validate()?;
        self.at.append(p);
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self> {
        Self::read_for(r,false)
    }
    pub(super) fn read_for(r:&mut Cursor<'_>,text:bool)->Result<Self>{
        Ok(Self {
            request: Request::read_for(r,text)?,
            issued: r.u64()?,
            published: r.u64()?,
            native_manifest: digest(r)?,
            reports: digest(r)?,
            at: crate::command::InstantValue::read(r)?,
        })
    }
    pub fn canonical(&self) -> Result<Vec<u8>> {
        let mut p = vec![];
        self.append(&mut p)?;
        Ok(p)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Selection {
    pub request: Request,
    pub rank: Option<u16>,
    pub probe: bool,
}
impl Selection {
    pub fn canonical(&self) -> Result<Vec<u8>> {
        let mut p = self.request.canonical()?;
        if self.probe {
            if self.rank.is_some() {
                return Err(CodecError::Inconsistent);
            }
            p.push(2);
            return Ok(p);
        }
        match self.rank {
            None => p.push(0),
            Some(n) if usize::from(n) < MAX_PAGES => {
                p.push(1);
                p.extend(n.to_be_bytes());
            }
            _ => return Err(CodecError::Bounds),
        }
        Ok(p)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_for(bytes,false)
    }
    pub fn decode_for(bytes:&[u8],text:bool)->Result<Self>{
        let mut r = Cursor::new(bytes);
        let request = Request::read_for(&mut r,text)?;
        let mode = r.u8()?;
        let rank = match mode {
            0 | 2 => None,
            1 => Some(r.u16()?),
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        let v = Self {
            request,
            rank,
            probe: mode == 2,
        };
        if v.canonical()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}

fn ident(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .enumerate()
            .all(|(i, b)| b.is_ascii_alphabetic() || b == b'_' || (i > 0 && b.is_ascii_digit()))
}
fn parse_topk(sql: &str, t: &ManagedTableTarget, column: &str) -> Result<(u8, u16)> {
    exact_topk(sql, t, column).map(|(m, k, _)| (m, k))
}
fn exact_topk(sql: &str, t: &ManagedTableTarget, column: &str) -> Result<(u8, u16, Vec<u8>)> {
    if sql.len() > MAX_SQL
        || !sql.is_ascii()
        || ![&*t.catalog, &*t.schema, &*t.table, column]
            .into_iter()
            .all(ident)
    {
        return Err(CodecError::Bounds);
    }
    // Strict subset. Never search for FROM as a substring; comments, quotes, subqueries, multiple
    // statements and opaque expressions must not be able to name a different table.
    let mut tokens = Vec::new();
    let a = sql.as_bytes();
    let mut j = 0;
    while j < a.len() {
        let b = a[j];
        if b.is_ascii_whitespace() {
            j += 1;
            continue;
        }
        let pos = j;
        j += 1;
        if b.is_ascii_alphanumeric() || matches!(b, b'_' | b'+' | b'-' | b'.') {
            while j < a.len()
                && (a[j].is_ascii_alphanumeric() || matches!(a[j], b'_' | b'+' | b'-' | b'.'))
            {
                j += 1;
            }
        } else if !b"(),[]".contains(&b) {
            return Err(CodecError::Kind);
        }
        tokens.push(&sql[pos..j]);
    }
    let mut i = 0;
    fn take<'a>(t: &[&'a str], i: &mut usize) -> Result<&'a str> {
        let s = t.get(*i).copied().ok_or(CodecError::Truncated)?;
        *i += 1;
        Ok(s)
    }
    fn expect(t: &[&str], i: &mut usize, s: &str) -> Result<()> {
        if !take(t, i)?.eq_ignore_ascii_case(s) {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    expect(&tokens, &mut i, "SELECT")?;
    if !ident(take(&tokens, &mut i)?) {
        return Err(CodecError::Kind);
    }
    expect(&tokens, &mut i, ",")?;
    let from = i;
    let metric = match take(&tokens, &mut i)?.to_ascii_uppercase().as_str() {
        "L2_DISTANCE" => 1,
        "COSINE_DISTANCE" => 2,
        _ => return Err(CodecError::Kind),
    };
    expect(&tokens, &mut i, "(")?;
    expect(&tokens, &mut i, column)?;
    expect(&tokens, &mut i, ",")?;
    expect(&tokens, &mut i, "ARRAY")?;
    expect(&tokens, &mut i, "[")?;
    let mut vector = Vec::new();
    let mut dims = 0;
    loop {
        let s = take(&tokens, &mut i)?;
        if s.len() > 32
            || !s
                .bytes()
                .all(|b| b.is_ascii_digit() || b".eE+-".contains(&b))
            || !s.parse::<f32>().is_ok_and(f32::is_finite)
        {
            return Err(CodecError::Bounds);
        }
        vector.extend(
            s.parse::<f32>()
                .map_err(|_| CodecError::Bounds)?
                .to_le_bytes(),
        );
        dims += 1;
        if dims > 2048 {
            return Err(CodecError::Bounds);
        }
        match take(&tokens, &mut i)? {
            "]" => break,
            "," => {}
            _ => return Err(CodecError::Kind),
        }
    }
    expect(&tokens, &mut i, ")")?;
    let expression = &tokens[from..i];
    expect(&tokens, &mut i, "AS")?;
    if !ident(take(&tokens, &mut i)?) {
        return Err(CodecError::Kind);
    }
    expect(&tokens, &mut i, "FROM")?;
    expect(
        &tokens,
        &mut i,
        &format!("{}.{}.{}", t.catalog, t.schema, t.table),
    )?;
    expect(&tokens, &mut i, "ORDER")?;
    expect(&tokens, &mut i, "BY")?;
    for s in expression {
        expect(&tokens, &mut i, s)?;
    }
    if tokens.get(i).is_some_and(|s| s.eq_ignore_ascii_case("ASC")) {
        i += 1;
    }
    expect(&tokens, &mut i, "LIMIT")?;
    let s = take(&tokens, &mut i)?;
    let k = s.parse::<u16>().map_err(|_| CodecError::Bounds)?;
    if k == 0 || k > 4096 || s != k.to_string() || i != tokens.len() {
        return Err(CodecError::Bounds);
    }
    Ok((metric, k, vector))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn original_ann_sql_only_admits_its_exact_physical_source_and_expression() {
        let t = ManagedTableTarget {
            tenant: "tenant".into(),
            catalog: "store".into(),
            catalog_incarnation: "inc".into(),
            schema: "default".into(),
            table: "vectors".into(),
            table_uuid: [4; 16],
        };
        let sql = "SELECT id, L2_DISTANCE(embedding, ARRAY[0.1, -2.0E-3]) AS dist FROM store.default.vectors ORDER BY L2_DISTANCE(embedding, ARRAY[0.1, -2.0E-3]) ASC LIMIT 5";
        assert_eq!(parse_topk(sql, &t, "embedding"), Ok((1, 5)));
        let (metric, k, vector) = exact_topk(sql, &t, "embedding").unwrap();
        assert_eq!((metric, k), (1, 5));
        assert_eq!(
            vector,
            [0.1f32.to_le_bytes(), (-2.0e-3f32).to_le_bytes()].concat()
        );
        assert_ne!(
            exact_topk(&sql.replace("0.1", "0.2"), &t, "embedding")
                .unwrap()
                .2,
            vector
        );
        for bad in [
            sql.replace("store.default.vectors", "store.default.x"),
            sql.replace("FROM", "FROM (SELECT * FROM"),
            sql.replace(" LIMIT", "; LIMIT"),
            sql.replace("embedding", "mask"),
            sql.replace("0.1", "NaN"),
            sql.replacen("-2.0E-3", "1", 1),
            sql.replace("ASC", "DESC"),
            format!("{sql} UNION SELECT 1"),
            "SELECT 1".into(),
        ] {
            assert!(parse_topk(&bad, &t, "embedding").is_err(), "{bad}");
        }
    }
}
