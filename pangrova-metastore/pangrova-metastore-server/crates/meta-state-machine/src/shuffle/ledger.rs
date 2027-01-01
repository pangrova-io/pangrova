//! A scope owns all allocation names and the currently published metadata
//! tree. Tree staging cannot overwrite a page or change access.
use super::*;
use meta_protocol::shuffle::ledger::{Book, Change, ACTIVE, MAX_ALLOCATIONS};
use meta_storage::{ScanStart, StateFamily};

pub struct Scope {
    pub revision: u64,
    pub owner: Owner,
    pub expires_ms: u64,
    pub book: Book,
}

impl Selection<'_, '_, '_> {
    pub(super) fn scope(&mut self, query: &str) -> io::Result<Option<Scope>> {
        let Some(r) = self.record(Key::Book(query))? else {
            return Ok(None);
        };
        let Row::Book(book) = r.row else {
            return Err(err("shuffle inventory mismatch"));
        };
        let Some(Row::Scope(owner, expires_ms)) = self.row(Key::Scope(query))? else {
            return Err(err("shuffle scope absent"));
        };
        Ok(Some(Scope {
            revision: r.revision,
            owner,
            expires_ms,
            book,
        }))
    }
    pub(super) fn next(&self, after: &str) -> io::Result<Option<String>> {
        let mut prefix = Key::Book("x").encode(self.g).map_err(err)?;
        prefix.truncate(prefix.len() - 3);
        let mut end = prefix.clone();
        *end.last_mut().ok_or_else(|| err("inventory key"))? += 1;
        let key;
        let start = if after.is_empty() {
            ScanStart::Inclusive(&prefix)
        } else {
            key = Key::Book(after).encode(self.g).map_err(err)?;
            ScanStart::Exclusive(&key)
        };
        let mut cursor = self
            .view
            .state_cursor(StateFamily::State, start, Some(&end))
            .map_err(err)?;
        let page = cursor.next_page(1, 32 * 1024).map_err(err)?;
        let Some(first) = page.records.first() else {
            return Ok(None);
        };
        let record = validate_relative_record(false, &first.key[9..], &first.value).map_err(err)?;
        prior(record.revision, self.before.index)?;
        let Row::Book(book) = record.row else {
            return Err(err("shuffle inventory key"));
        };
        Ok(Some(book.query))
    }
    pub(super) fn reserve(
        &mut self,
        registration: &Registration,
        writes: &mut Vec<Row>,
    ) -> Plan<()> {
        let query = &registration.owner.query;
        let mut book = match self.row(Key::Book(query))? {
            None => Book {
                query: query.clone(),
                ids: vec![],
                phase: ACTIVE,
                root: [0; 32],
            },
            Some(Row::Book(book)) if book.phase == ACTIVE => book,
            Some(Row::Book(_)) => return Ok(Err(Refusal::Permission)),
            _ => return Err(err("shuffle inventory mismatch")),
        };
        if let Err(i) = book.ids.binary_search(&registration.shuffle) {
            if book.ids.len() >= MAX_ALLOCATIONS {
                return Ok(Err(Refusal::Capacity));
            }
            book.ids.insert(i, registration.shuffle.clone());
        }
        writes.push(Row::Book(book));
        Ok(Ok(()))
    }
    pub(super) fn ledger(
        &mut self,
        change: &Change,
        writes: &mut Vec<Row>,
    ) -> Plan<Option<Allocation>> {
        match change {
            Change::Stage(page) => {
                if self.row(Key::Book(&page.query))?.is_none() {
                    return Ok(Err(Refusal::Permission));
                }
                let key = Key::Page(&page.query, page.digest());
                if let Some(existing) = self.row(key)? {
                    return Ok(if existing == Row::Page(page.clone()) {
                        Ok(None)
                    } else {
                        Err(Refusal::Conflict)
                    });
                }
                for child in page.children().map_err(err)? {
                    if self.row(Key::Page(&page.query, child))?.is_none() {
                        return Ok(Err(Refusal::Conflict));
                    }
                }
                writes.push(Row::Page(page.clone()));
            }
            Change::Publish(v) => {
                let Some(mut scope) = self.scope(&v.query)? else {
                    return Ok(Err(Refusal::Permission));
                };
                let (before, after) = v.transition().map_err(err)?;
                let now =
                    i128::from(self.at.epoch_second) * 1000 + i128::from(self.at.nano / 1_000_000);
                if scope.revision != v.expected
                    || scope.book.phase != before
                    || scope.expires_ms > v.expires_ms
                {
                    return Ok(Err(Refusal::Conflict));
                }
                if now >= i128::from(v.valid_until_ms) {
                    return Ok(Err(Refusal::Expired));
                }
                if let Some(owner) = &v.owner {
                    if (owner != &scope.owner
                        && !(matches!(v.mode, 2 | 8 | 9 | 10) && owner.token > scope.owner.token))
                        || self.live_anchor(owner)?.is_none_or(|anchor| {
                            anchor.shuffle_sealed && !matches!(v.mode, 2 | 9)
                        })
                    {
                        return Ok(Err(Refusal::Permission));
                    }
                    if let Some(rev) = v.proof_revision {
                        let observed = match self.evidence(owner, None, None)? {
                            Ok(v) => v,
                            Err(r) => return Ok(Err(r)),
                        };
                        if rev != observed.revision || observed.recovery != 1 {
                            return Ok(Err(Refusal::Conflict));
                        }
                    }
                } else if v.mode == 3
                    && (now < i128::from(scope.expires_ms) || self.live(&scope.owner)?)
                {
                    return Ok(Err(Refusal::Permission));
                }
                if self.row(Key::Page(&v.query, v.root))?.is_none() {
                    return Ok(Err(Refusal::Conflict));
                }
                if matches!(v.mode, 2 | 8 | 9) {
                    let Some(owner) = &v.owner else {
                        return Ok(Err(Refusal::Permission));
                    };
                    writes.push(Row::Scope(owner.clone(), v.expires_ms));
                } else if scope.expires_ms != v.expires_ms {
                    if v.mode != 1 {
                        return Ok(Err(Refusal::Permission));
                    }
                    writes.push(Row::Scope(scope.owner, v.expires_ms));
                }
                scope.book.root = v.root;
                scope.book.phase = after;
                writes.push(Row::Book(scope.book));
            }
        }
        Ok(Ok(None))
    }
}
