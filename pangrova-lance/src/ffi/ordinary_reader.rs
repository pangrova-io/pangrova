//! Existing ordinary FILE and managed Dataset reader ABI on the one modern SDK graph.
//! The retained Dataset partition route has separate original authorities;
//! this physical-file path cannot infer any of them.
use std::{ffi::{c_char, CStr}, ptr, slice};

use arrow_array::{ffi::FFI_ArrowArray, RecordBatch};
use arrow_schema::{ffi::FFI_ArrowSchema, Schema};
use futures::{stream::{self, BoxStream}, StreamExt};
use lance_file::reader::FileReader;
use prost::Message;

use crate::{
    canonical::pangrova::protocol::v2::{
        file_split_detail::ReadUnit, FileFormat, FileSplitDetail, PhysicalFileScanDetail,
    },
    ffi::reader::ffi,
    ffi::storage::{scoped_storage, LanceCStorage},
    read::physical_file::{open_ordinary_file, read_projected},
    read::reader_output::{bounded_batch, next_nonempty, ReadProgress, MAX_BATCH_ROWS},
    storage::execution_context::StorageContext,
};

enum ReadSource {
    Physical { file: FileReader, scan: PhysicalFileScanDetail },
    #[cfg(feature = "managed-dataset-abi")]
    Dataset { dataset: lance::Dataset, fragment: lance_table::format::Fragment },
}

pub struct LanceCReader {
    // Drop the SDK stream and reader before their original runtime owner.
    stream: Option<BoxStream<'static, lance_core::Result<RecordBatch>>>,
    pending: Option<RecordBatch>,
    source: ReadSource,
    projection: Option<Vec<String>>,
    progress: ReadProgress,
    emitted_rows: u64,
    last_row_start: u64,
    #[cfg(feature = "managed-dataset-abi")]
    last_partition_row_offset: Option<u32>,
    storage: StorageContext,
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_reader_open(
    storage: *const LanceCStorage, uri: *const c_char, version: u64,
    detail: *const u8, detail_len: usize, physical_file_size: u64,
) -> *mut LanceCReader {
    ffi(ptr::null_mut(), || {
        if uri.is_null() || version == 0 || detail.is_null() || detail_len == 0 || detail_len > 64 * 1024 {
            return Err("Reader requires an exact version and bounded canonical read unit".into());
        }
        let uri = unsafe { CStr::from_ptr(uri) }.to_str().map_err(|_| "Invalid physical FILE URI")?;
        let storage = scoped_storage(storage, uri, None)?;
        let detail = FileSplitDetail::decode(unsafe { slice::from_raw_parts(detail, detail_len) })
            .map_err(|_| "Malformed canonical FileSplitDetail")?;
        if detail.file_format != FileFormat::Lance as i32 {
            return Err("Reader requires exact FILE_FORMAT_LANCE".into());
        }
        let source = match detail.read_unit {
            Some(ReadUnit::PhysicalFileScan(scan)) => {
                let file = storage.runtime().block_on(open_ordinary_file(&storage, uri, physical_file_size, &scan))
                    .map_err(|error| error.to_string())?;
                ReadSource::Physical { file, scan }
            }
            #[cfg(feature = "managed-dataset-abi")]
            Some(ReadUnit::ScanPartition(partition)) => {
                if physical_file_size != 0 || partition.exact_read_receipts.is_some() {
                    return Err("Ordinary Dataset reader requires its original immutable membership".into());
                }
                let reference = partition.accepted_snapshot.as_ref().ok_or("Dataset read lacks accepted source")?;
                crate::table::managed_reference::validate(reference, uri, version)?;
                let dataset = storage.runtime().block_on(crate::read::managed::open(&storage, reference))?;
                let fragment = crate::read::managed::select(&storage, uri, version, &dataset, &partition)?;
                ReadSource::Dataset { dataset, fragment }
            }
            _ => return Err("Reader requires an explicitly supported ordinary read unit".into()),
        };
        Ok(Box::into_raw(Box::new(LanceCReader {
            stream: None, pending: None, source, projection: None,
            progress: ReadProgress::default(), emitted_rows: 0, last_row_start: 0,
            #[cfg(feature = "managed-dataset-abi")]
            last_partition_row_offset: None,
            storage,
        })))
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_reader_schema(
    reader: *const LanceCReader, out: *mut FFI_ArrowSchema,
) -> i32 {
    ffi(-1, || {
        let reader = unsafe { reader.as_ref() }.ok_or("Reader must not be NULL")?;
        if out.is_null() { return Err("Schema output must not be NULL".into()); }
        let schema: Schema = match &reader.source {
            ReadSource::Physical { file, .. } => file.schema().as_ref().into(),
            #[cfg(feature = "managed-dataset-abi")]
            ReadSource::Dataset { dataset, .. } => dataset.schema().into(),
        };
        let schema = FFI_ArrowSchema::try_from(&schema).map_err(|error| error.to_string())?;
        unsafe { ptr::write(out, schema); }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_reader_set_projection(
    reader: *mut LanceCReader, columns: *const *const c_char, count: usize,
) -> i32 {
    ffi(-1, || {
        let reader = unsafe { reader.as_mut() }.ok_or("Reader must not be NULL")?;
        if columns.is_null() || count == 0
                || (count > 4096 && matches!(&reader.source, ReadSource::Physical { .. }))
                || !reader.progress.projection_mutable() {
            return Err("Physical projection is bounded and cannot change after scanning starts".into());
        }
        let mut names = Vec::with_capacity(count);
        for column in unsafe { slice::from_raw_parts(columns, count) } {
            if column.is_null() { return Err("Projection column must not be NULL".into()); }
            let name = unsafe { CStr::from_ptr(*column) }.to_str().map_err(|_| "Invalid physical column")?;
            if name.is_empty() || names.iter().any(|prior| prior == name) {
                return Err("Physical projection has an empty or duplicate column".into());
            }
            names.push(name.to_owned());
        }
        reader.projection = Some(names);
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_reader_next(
    reader: *mut LanceCReader, out_array: *mut FFI_ArrowArray, out_schema: *mut FFI_ArrowSchema,
    max_rows: u64,
) -> i32 {
    ffi(-1, || {
        let reader = unsafe { reader.as_mut() }.ok_or("Reader must not be NULL")?;
        if out_array.is_null() || out_schema.is_null() {
            return Err("Arrow array and schema outputs are required".into());
        }
        let Some(requested) = reader.progress.begin(max_rows, MAX_BATCH_ROWS as usize)? else {
            return Ok(0);
        };
        if reader.stream.is_none() {
            let stream = match &reader.source {
                ReadSource::Physical { file, scan } => {
                    let interval = scan.row_start..scan.row_end;
                    if interval.is_empty() {
                        stream::empty().boxed()
                    } else {
                        let columns: Vec<_> = if let Some(projection) = &reader.projection {
                            projection.iter().map(String::as_str).collect()
                        } else {
                            file.schema().fields.iter().map(|field| field.name.as_str()).collect()
                        };
                        reader.storage.runtime().block_on(read_projected(file, &columns, interval, 8192))
                            .map_err(|error| error.to_string())?
                    }
                }
                #[cfg(feature = "managed-dataset-abi")]
                ReadSource::Dataset { dataset, fragment } => {
                    reader.storage.runtime().block_on(crate::read::managed::start(
                        dataset, fragment, reader.projection.as_deref()))?
                }
            };
            reader.stream = Some(stream);
        }
        let stream = reader.stream.as_mut().ok_or("Physical reader has no stream")?;
        let next = next_nonempty(|| {
            reader.pending.take().map(Ok).or_else(|| reader.storage.runtime().block_on(stream.next()))
        });
        match next {
            Some(Ok(batch)) => {
                let (batch, remainder) = bounded_batch(batch, requested);
                let row_facts = match &reader.source {
                    ReadSource::Physical { scan, .. } => {
                        let count = batch.num_rows() as u64;
                        let next_row = reader.emitted_rows.checked_add(count).ok_or("Physical row count overflow")?;
                        if next_row > scan.row_end - scan.row_start {
                            return Err("Physical reader exceeded its original row interval".into());
                        }
                        Some((scan.row_start + reader.emitted_rows, next_row))
                    }
                    #[cfg(feature = "managed-dataset-abi")]
                    ReadSource::Dataset { .. } => None,
                };
                #[cfg(feature = "managed-dataset-abi")]
                let batch = match &reader.source {
                    ReadSource::Dataset { fragment, .. }
                        if crate::read::scan_identity::requested(reader.projection.as_deref()) =>
                    {
                        crate::read::scan_identity::materialize(&batch, fragment,
                            reader.projection.as_ref().unwrap(), &mut reader.last_partition_row_offset)?
                    }
                    _ => batch,
                };
                let (array, schema) = reader.progress.emit(batch)?;
                reader.pending = remainder;
                if let Some((row_start, next_row)) = row_facts {
                    reader.last_row_start = row_start;
                    reader.emitted_rows = next_row;
                }
                unsafe { ptr::write(out_array, array); ptr::write(out_schema, schema); }
                Ok(1)
            }
            Some(Err(error)) => Err(error.to_string()),
            None => {
                match &reader.source {
                    ReadSource::Physical { scan, .. } => {
                        if reader.emitted_rows != scan.row_end - scan.row_start {
                            return Err("Physical reader ended before its original row interval".into());
                        }
                    }
                    #[cfg(feature = "managed-dataset-abi")]
                    ReadSource::Dataset { .. } => {}
                }
                reader.progress.exhausted();
                Ok(0)
            }
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_reader_last_batch_row_start(
    reader: *const LanceCReader, out: *mut u64,
) -> i32 {
    ffi(-1, || {
        let reader = unsafe { reader.as_ref() }.ok_or("Reader must not be NULL")?;
        if out.is_null() || reader.emitted_rows == 0 {
            return Err("Physical position requires an emitted FILE batch".into());
        }
        unsafe { ptr::write(out, reader.last_row_start); }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_reader_close(reader: *mut LanceCReader) {
    ffi((), || {
        if !reader.is_null() { drop(unsafe { Box::from_raw(reader) }); }
        Ok(())
    })
}
