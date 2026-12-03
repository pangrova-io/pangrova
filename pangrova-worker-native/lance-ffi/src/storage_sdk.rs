//! Object Store SDK 0.10 representation adapter. Control metadata policy is
//! shared with the modern cohort rather than duplicating storage semantics.
use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::{GetResult, GetResultPayload};

pub(crate) type ObjectOffset = usize;
pub(crate) type StageMultipartOptions = object_store::PutMultipartOpts;

pub(crate) fn wrap_get_stream(
    original: GetResult,
    wrap: impl FnOnce(
        BoxStream<'static, object_store::Result<Bytes>>,
    ) -> BoxStream<'static, object_store::Result<Bytes>>,
) -> GetResult {
    let meta = original.meta.clone();
    let attributes = original.attributes.clone();
    let range = original.range.clone();
    let payload = GetResultPayload::Stream(wrap(original.into_stream()));
    GetResult {
        payload,
        meta,
        range,
        attributes,
    }
}
