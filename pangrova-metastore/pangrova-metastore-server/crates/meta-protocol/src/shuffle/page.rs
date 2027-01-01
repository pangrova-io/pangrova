//! Ordinary logical attempt-page assembly over one already selected view.
//! Physical storage pages may be short because of byte budgets. A short
//! physical page with a continuation is not the end of the logical page.
use super::{BatchData, MAX_BIGINT};
use crate::codec::CodecError;

/// The exact batch records of one logical page, in batch-sequence order.
/// The continuation is present only when the selected view has more records.
#[derive(Debug, Eq, PartialEq)]
pub struct AttemptPage {
    pub batches: Vec<BatchData>,
    pub next_after: Option<u64>,
}

/// A logical page spans one or more physical reads. Selection of the attempt,
/// partition, and pinned read view belongs to the existing typed transaction.
pub struct AttemptPageBuilder {
    previous: Option<u64>,
    limit: usize,
    batches: Vec<BatchData>,
}

pub enum AttemptPageProgress {
    More(AttemptPageBuilder),
    Complete(AttemptPage),
}

impl AttemptPageBuilder {
    /// The original production per-attempt logical batch page bound.
    pub const MAX_ROWS: usize = 1_000;

    /// None starts at the beginning; otherwise the position is exclusive.
    pub fn new(after: Option<u64>, limit: usize) -> Result<Self, CodecError> {
        if after.is_some_and(|sequence| sequence > MAX_BIGINT)
            || limit == 0
            || limit > Self::MAX_ROWS
        {
            return Err(CodecError::Bounds);
        }
        Ok(Self {
            previous: after,
            limit,
            batches: Vec::new(),
        })
    }

    /// The typed caller can request at most this many additional records
    /// from the same pinned storage cursor, also subject to its byte limit.
    pub fn remaining(&self) -> usize {
        self.limit - self.batches.len()
    }

    /// Consume one physical page of ordinary batch payloads from the
    /// already selected view. Do not sort, skip, truncate, or infer EOF
    /// from the physical page's row count. A failure consumes this builder,
    /// so an incomplete logical result cannot be returned after that failure.
    pub fn accept_chunk<'a>(
        mut self,
        payloads: impl IntoIterator<Item = &'a [u8]>,
        has_more: bool,
    ) -> Result<AttemptPageProgress, CodecError> {
        let old_len = self.batches.len();
        for payload in payloads {
            if self.remaining() == 0 {
                return Err(CodecError::Bounds);
            }
            let batch = BatchData::decode_payload(payload)?;
            if self
                .previous
                .is_some_and(|sequence| batch.batch_sequence <= sequence)
            {
                return Err(CodecError::Inconsistent);
            }
            self.previous = Some(batch.batch_sequence);
            self.batches.push(batch);
        }
        if old_len == self.batches.len() && (has_more || old_len != 0) {
            return Err(CodecError::Inconsistent);
        }
        if has_more && self.remaining() > 0 {
            return Ok(AttemptPageProgress::More(self));
        }
        Ok(AttemptPageProgress::Complete(AttemptPage {
            next_after: if has_more { self.previous } else { None },
            batches: self.batches,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(sequence: u64) -> BatchData {
        BatchData {
            batch_sequence: sequence,
            output_sequence: sequence.is_multiple_of(2).then_some(10_000 - sequence),
            object_key: format!("data/{sequence}.bin"),
            size_bytes: (1_u64 << 53) + sequence + 1,
            row_count: MAX_BIGINT - sequence,
            checksum: std::array::from_fn(|index| sequence.to_be_bytes()[index % 8]),
        }
    }

    fn selected(
        builder: AttemptPageBuilder,
        batches: &[BatchData],
        more: bool,
    ) -> Result<AttemptPageProgress, CodecError> {
        let encoded = batches
            .iter()
            .map(|batch| batch.encode_payload().unwrap())
            .collect::<Vec<_>>();
        builder.accept_chunk(encoded.iter().map(Vec::as_slice), more)
    }

    fn more(progress: AttemptPageProgress) -> AttemptPageBuilder {
        match progress {
            AttemptPageProgress::More(builder) => builder,
            AttemptPageProgress::Complete(_) => {
                panic!("short physical page truncated the logical page")
            }
        }
    }

    fn complete(progress: AttemptPageProgress) -> AttemptPage {
        match progress {
            AttemptPageProgress::Complete(page) => page,
            AttemptPageProgress::More(_) => panic!("logical page not completed"),
        }
    }

    #[test]
    fn one_logical_page_spans_short_physical_pages_without_dropping_rows_or_metrics() {
        let all = (0..1002).map(data).collect::<Vec<_>>();
        let builder = AttemptPageBuilder::new(None, 1000).unwrap();
        let builder = more(selected(builder, &all[..257], true).unwrap());
        assert_eq!(builder.remaining(), 743);
        let builder = more(selected(builder, &all[257..768], true).unwrap());
        assert_eq!(builder.remaining(), 232);
        let first = complete(selected(builder, &all[768..1000], true).unwrap());
        assert_eq!(first.batches, all[..1000]);
        assert_eq!(first.next_after, Some(999));

        let next = AttemptPageBuilder::new(first.next_after, 1000).unwrap();
        let last = complete(selected(next, &all[1000..], false).unwrap());
        assert_eq!(last.batches, all[1000..]);
        assert_eq!(last.next_after, None);
        assert_eq!([first.batches, last.batches].concat(), all);
    }

    #[test]
    fn full_terminal_and_empty_pages_do_not_invent_continuations() {
        let builder = AttemptPageBuilder::new(None, 2).unwrap();
        let terminal = complete(selected(builder, &[data(0), data(1)], false).unwrap());
        assert_eq!(terminal.batches, vec![data(0), data(1)]);
        assert_eq!(terminal.next_after, None);
        let empty =
            complete(selected(AttemptPageBuilder::new(None, 2).unwrap(), &[], false).unwrap());
        assert!(empty.batches.is_empty());
        assert_eq!(empty.next_after, None);

        let builder =
            more(selected(AttemptPageBuilder::new(None, 2).unwrap(), &[data(0)], true).unwrap());
        assert!(matches!(
            selected(builder, &[], false),
            Err(CodecError::Inconsistent)
        ));
    }

    #[test]
    fn batch_order_is_the_original_exclusive_order_not_output_order() {
        let records = vec![data(2), data(4), data(10)];
        let builder = more(
            selected(
                AttemptPageBuilder::new(Some(1), 3).unwrap(),
                &records[..1],
                true,
            )
            .unwrap(),
        );
        let page = complete(selected(builder, &records[1..], true).unwrap());
        assert_eq!(page.batches, records);
        assert_eq!(page.next_after, Some(10));
    }

    #[test]
    fn invalid_ordinary_row_boundaries_cannot_become_partial_results() {
        assert!(matches!(
            selected(
                AttemptPageBuilder::new(None, 1).unwrap(),
                &[data(0), data(1)],
                false
            ),
            Err(CodecError::Bounds)
        ));
        assert!(matches!(
            selected(
                AttemptPageBuilder::new(Some(3), 2).unwrap(),
                &[data(3)],
                false
            ),
            Err(CodecError::Inconsistent)
        ));
        let builder =
            more(selected(AttemptPageBuilder::new(None, 2).unwrap(), &[data(2)], true).unwrap());
        assert!(matches!(
            selected(builder, &[data(1)], false),
            Err(CodecError::Inconsistent)
        ));
        assert!(matches!(
            selected(AttemptPageBuilder::new(None, 2).unwrap(), &[], true),
            Err(CodecError::Inconsistent)
        ));
        assert!(matches!(
            AttemptPageBuilder::new(None, 0),
            Err(CodecError::Bounds)
        ));
        assert!(matches!(
            AttemptPageBuilder::new(None, AttemptPageBuilder::MAX_ROWS + 1),
            Err(CodecError::Bounds)
        ));
        assert!(matches!(
            AttemptPageBuilder::new(Some(MAX_BIGINT + 1), 1),
            Err(CodecError::Bounds)
        ));
    }
}
