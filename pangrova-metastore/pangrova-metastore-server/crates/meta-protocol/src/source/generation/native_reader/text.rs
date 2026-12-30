// SPDX-License-Identifier: Apache-2.0
//! Physical shape of a text reader. This accepts neither an ANN-only read nor an
//! arbitrary expression. The same operands are reconstructed independently from
//! the selected Native task; a raw query fingerprint alone is not a plan proof.
use super::*;
#[derive(Debug, PartialEq)]
pub struct Shape {
    pub term: String,
    pub text_column: String,
    pub projected_id: String,
    pub vector_column: Option<String>,
    pub vector: Vec<f32>,
    pub k: u16,
}
impl Shape {
    pub fn seal(&self) -> Hash {
        let mut v = b"PANGROVA-TEXT-ORIGINAL-QUERY-V1\0".to_vec();
        v.push(if self.vector_column.is_some() { 2 } else { 1 });
        for x in [
            &self.projected_id,
            &self.text_column,
            &self.term,
            self.vector_column.as_deref().unwrap_or(""),
        ] {
            v.extend((x.len() as u16).to_be_bytes());
            v.extend(x.as_bytes());
        }
        v.extend(self.k.to_be_bytes());
        v.extend((self.vector.len() as u16).to_be_bytes());
        for x in &self.vector {
            v.extend(x.to_le_bytes());
        }
        sha256(&v)
    }
}
struct Tokens<'a> {
    v: Vec<&'a str>,
    i: usize,
}
impl<'a> Tokens<'a> {
    fn next(&mut self) -> Result<&'a str> {
        let v = self.v.get(self.i).copied().ok_or(CodecError::Truncated)?;
        self.i += 1;
        Ok(v)
    }
    fn eat(&mut self, x: &str) -> Result<()> {
        if self.next()?.eq_ignore_ascii_case(x) {
            Ok(())
        } else {
            Err(CodecError::Kind)
        }
    }
    fn ident(&mut self) -> Result<String> {
        let v = self.next()?;
        if ident(v) {
            Ok(v.to_ascii_lowercase())
        } else {
            Err(CodecError::Kind)
        }
    }
    fn term(&mut self) -> Result<String> {
        let s = self.next()?;
        let v = s
            .strip_prefix('\'')
            .and_then(|s| s.strip_suffix('\''))
            .ok_or(CodecError::Kind)?;
        if v.is_empty()
            || v.len() > 128
            || !v.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err(CodecError::Bounds);
        }
        Ok(v.to_owned())
    }
}
pub fn parse(sql: &str, t: &ManagedTableTarget, column: &str) -> Result<Shape> {
    if sql.is_empty()
        || sql.len() > MAX_SQL
        || !sql.is_ascii()
        || ![&*t.catalog, &*t.schema, &*t.table, column]
            .into_iter()
            .all(ident)
    {
        return Err(CodecError::Bounds);
    }
    let a = sql.as_bytes();
    let mut v = vec![];
    let mut i = 0;
    while i < a.len() {
        let b = a[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        let from = i;
        i += 1;
        if b == b'\'' {
            while i < a.len() && a[i] != b'\'' {
                i += 1
            }
            if i == a.len() {
                return Err(CodecError::Truncated);
            }
            i += 1
        } else if b.is_ascii_alphanumeric() || b"_+.-".contains(&b) {
            while i < a.len() && (a[i].is_ascii_alphanumeric() || b"_+.-".contains(&a[i])) {
                i += 1
            }
        } else if !b"(),[]".contains(&b) {
            return Err(CodecError::Kind);
        }
        v.push(&sql[from..i]);
    }
    let mut x = Tokens { v, i: 0 };
    x.eat("SELECT")?;
    let projected_id = x.ident()?;
    x.eat(",")?;
    let start = x.i;
    let bm = x.next()?;
    let hybrid = if bm.eq_ignore_ascii_case("BM25_SCORE") {
        false
    } else if bm.eq_ignore_ascii_case("L2_DISTANCE") {
        true
    } else {
        return Err(CodecError::Kind);
    };
    x.eat("(")?;
    let arg = x.ident()?;
    x.eat(",")?;
    let mut vector = Vec::new();
    let mut score_term = None;
    if hybrid {
        x.eat("ARRAY")?;
        x.eat("[")?;
        loop {
            let n = x.next()?;
            if n.len() > 32
                || !n
                    .bytes()
                    .all(|b| b.is_ascii_digit() || b".Ee+-".contains(&b))
                || vector.len() >= 2048
            {
                return Err(CodecError::Bounds);
            }
            let f = n.parse::<f32>().map_err(|_| CodecError::Bounds)?;
            if !f.is_finite() {
                return Err(CodecError::Bounds);
            }
            vector.push(f);
            match x.next()? {
                "]" => break,
                "," => {}
                _ => return Err(CodecError::Kind),
            }
        }
    } else {
        if !arg.eq_ignore_ascii_case(column) {
            return Err(CodecError::Kind);
        }
        score_term = Some(x.term()?);
    }
    x.eat(")")?;
    let stop = x.i;
    x.eat("AS")?;
    x.ident()?;
    x.eat("FROM")?;
    x.eat(&format!("{}.{}.{}", t.catalog, t.schema, t.table))?;
    x.eat("WHERE")?;
    x.eat("MATCH")?;
    x.eat("(")?;
    let text_column = x.ident()?;
    if !text_column.eq_ignore_ascii_case(column) || hybrid && arg == text_column {
        return Err(CodecError::Kind);
    }
    x.eat(",")?;
    let term = x.term()?;
    if score_term.is_some_and(|s| s != term) {
        return Err(CodecError::Inconsistent);
    }
    x.eat(")")?;
    x.eat("ORDER")?;
    x.eat("BY")?;
    for j in start..stop {
        let expected = x.v[j];
        let actual = x.next()?;
        if (expected.starts_with('\'') && expected != actual)
            || !actual.eq_ignore_ascii_case(expected)
        {
            return Err(CodecError::Inconsistent);
        }
    }
    if hybrid {
        if x.v.get(x.i).is_some_and(|s| s.eq_ignore_ascii_case("ASC")) {
            x.i += 1
        }
    } else {
        x.eat("DESC")?
    }
    x.eat("LIMIT")?;
    let raw = x.next()?;
    let k = raw.parse::<u16>().map_err(|_| CodecError::Bounds)?;
    if k == 0 || k > 4096 || raw != k.to_string() || x.i != x.v.len() {
        return Err(CodecError::Bounds);
    }
    Ok(Shape {
        projected_id,
        text_column,
        term,
        vector_column: hybrid.then_some(arg),
        vector,
        k,
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn match_and_global_bm25_or_hybrid_only_bind_the_original_terms_and_source() {
        let t = ManagedTableTarget {
            tenant: "t".into(),
            catalog: "cat".into(),
            catalog_incarnation: "inc".into(),
            schema: "s".into(),
            table: "docs".into(),
            table_uuid: [7; 16],
        };
        let b="SELECT id, BM25_SCORE(content, 'distributed') AS score FROM cat.s.docs WHERE MATCH(content, 'distributed') ORDER BY BM25_SCORE(content, 'distributed') DESC LIMIT 4";
        let h="SELECT id, L2_DISTANCE(embedding, ARRAY[1.0,2.0]) AS distance FROM cat.s.docs WHERE MATCH(content, 'distributed') ORDER BY L2_DISTANCE(embedding, ARRAY[1.0,2.0]) LIMIT 3";
        let bs = parse(b, &t, "content").unwrap();
        let hs = parse(h, &t, "content").unwrap();
        assert_eq!(bs.term, "distributed");
        assert_eq!(hs.vector, vec![1., 2.]);
        assert_ne!(bs.seal(), hs.seal());
        for bad in [
            b.replacen("'distributed'", "'DISTRIBUTED'", 1),
            b.replace("DESC", "ASC"),
            b.replace("cat.s.docs", "cat.x.docs"),
            b.replace("WHERE", "UNION SELECT 1 WHERE"),
            b.replace("MATCH(content", "MATCH(other"),
            h.replacen("1.0,2.0", "1.0,3.0", 1),
            h.replace("LIMIT 3", "LIMIT -1"),
            format!("{b};"),
            b.replace("distributed", "o''k"),
        ] {
            assert!(parse(&bad, &t, "content").is_err(), "{bad}");
        }
        assert!(super::super::parse_topk(b, &t, "content").is_err());
    }
}

pub fn identifier(name:&str)->bool{super::ident(name)}
