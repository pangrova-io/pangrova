//! Durable V1 Lance physical schema fingerprint.
//!
//! The original digest was SHA-256 over Arrow Rust 53.4.1's IPC schema message,
//! with all metadata removed. The digest is persisted in accepted manifests,
//! scan splits and write receipts. It is not an SDK-version-specific cache key.
//!
//! Only the owning SDK's Arrow Schema model and the official FlatBuffers builder are required.
//! Keep a single Arrow graph in the current runtime. Preserve this wire encoder
//! byte-for-byte compatible with Arrow 53's writer (see the SDK oracle tests).
//! In particular, *preserve* dictionary IDs instead of allocating them again.
//! The table slots/discriminants below come from Arrow IPC Schema.fbs and
//! Message.fbs. Write order and defaults are part of Pangrova's V1 digest.

use arrow_schema::{DataType, Field, IntervalUnit, Schema, TimeUnit, UnionMode};
use flatbuffers::{FlatBufferBuilder, ForwardsUOffset, TableFinishedWIPOffset, Vector, WIPOffset};
use sha2::{Digest, Sha256};

type Table = WIPOffset<TableFinishedWIPOffset>;
type Children<'a> = WIPOffset<Vector<'a, ForwardsUOffset<TableFinishedWIPOffset>>>;

/// SHA-256 of the exact historical V1 schema message; metadata is not included.
/// Semantic extensions (e.g. Blob v2) must be validated before this legacy
/// fingerprint is used. It cannot authenticate new format-specific metadata.
pub fn fingerprint(schema: &Schema) -> [u8; 32] {
    Sha256::digest(encode(schema)).into()
}

/// Reject a schema that Arrow IPC 53 could not encode before computing its V1
/// digest. The infallible historical helper is retained for existing callers;
/// a newer SDK must use this checked contract rather than trap on a new type.
pub fn try_fingerprint(schema: &Schema) -> Result<[u8; 32], arrow_schema::ArrowError> {
    #[allow(unreachable_patterns)] // The original SDK lacks newer types; do not mint V1 digests for them.
    fn validate(data_type: &DataType) -> Result<(), arrow_schema::ArrowError> {
        use DataType::*;
        match data_type {
            ListView(_) | LargeListView(_) => Err(arrow_schema::ArrowError::NotYetImplemented(
                "ListView and LargeListView have no V1 schema fingerprint".to_owned(),
            )),
            List(field) | LargeList(field) | FixedSizeList(field, _) | Map(field, _) => {
                validate(field.data_type())
            }
            Struct(fields) => fields
                .iter()
                .try_for_each(|field| validate(field.data_type())),
            Union(fields, _) => fields
                .iter()
                .try_for_each(|(_, field)| validate(field.data_type())),
            Dictionary(key, value) => {
                validate(key)?;
                validate(value)
            }
            RunEndEncoded(run_ends, values) => {
                validate(run_ends.data_type())?;
                validate(values.data_type())
            }
            Null | Boolean | Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16
            | UInt32 | UInt64 | Float16 | Float32 | Float64 | Utf8 | LargeUtf8
            | Utf8View | Binary | LargeBinary | BinaryView | FixedSizeBinary(_)
            | Date32 | Date64 | Decimal128(_, _) | Decimal256(_, _)
            | Time32(_) | Time64(_) | Timestamp(_, _) | Interval(_) | Duration(_) => Ok(()),
            _ => Err(arrow_schema::ArrowError::NotYetImplemented(
                "Schema type has no V1 fingerprint".to_owned(),
            )),
        }
    }
    schema
        .fields()
        .iter()
        .try_for_each(|field| validate(field.data_type()))?;
    Ok(fingerprint(schema))
}

/// Borrow a validated Arrow C Data Interface schema exported by any compatible
/// SDK; no ownership is transferred. The C Data normalization is intentional.
/// Internal Lance schema conversion must also preserve the original dictionary
/// ID and ordered flag semantics (C Data itself carries no dictionary ID).
///
/// # Safety
///
/// `schema` must point to a live, valid ArrowSchema per the C Data Interface,
/// including its children, strings, and metadata; the exporting owner retains
/// responsibility for release. Pointers may originate from C++ or another
/// compatible Arrow Rust version. This function never consumes the handle.
pub unsafe fn import_c_schema(
    schema: *const std::ffi::c_void,
) -> Result<Schema, arrow_schema::ArrowError> {
    if schema.is_null() {
        return Err(arrow_schema::ArrowError::CDataInterface(
            "Schema pointer must not be NULL".to_owned(),
        ));
    }
    // ArrowSchema is #[repr(C)] and defined by the Arrow C Data Interface.
    let borrowed = unsafe { &*schema.cast::<arrow_schema::ffi::FFI_ArrowSchema>() };
    Schema::try_from(borrowed)
}

pub(crate) fn encode(schema: &Schema) -> Vec<u8> {
    let mut builder = FlatBufferBuilder::new();
    let fields = schema
        .fields()
        .iter()
        .map(|field| encode_field(&mut builder, field))
        .collect::<Vec<_>>();
    let fields = builder.create_vector(&fields);

    // IPC Schema: endianness defaults to Little; metadata and features absent.
    let schema = builder.start_table();
    builder.push_slot_always(6, fields);
    let schema = builder.end_table(schema);

    // IPC Message: MetadataVersion V5, MessageHeader Schema, bodyLength 0.
    let message = builder.start_table();
    builder.push_slot(4, 4_i16, 0);
    builder.push_slot(6, 1_u8, 0);
    builder.push_slot(10, 0_i64, 0);
    builder.push_slot_always(8, schema);
    let message = builder.end_table(message);
    builder.finish(message, None);
    builder.finished_data().to_vec()
}

// Arrow IPC Type union discriminants, not Rust enum discriminants.
#[repr(u8)]
enum IpcType {
    Null = 1,
    Int = 2,
    FloatingPoint = 3,
    Binary = 4,
    Utf8 = 5,
    Bool = 6,
    Decimal = 7,
    Date = 8,
    Time = 9,
    Timestamp = 10,
    Interval = 11,
    List = 12,
    Struct = 13,
    Union = 14,
    FixedSizeBinary = 15,
    FixedSizeList = 16,
    Map = 17,
    Duration = 18,
    LargeBinary = 19,
    LargeUtf8 = 20,
    LargeList = 21,
    RunEndEncoded = 22,
    BinaryView = 23,
    Utf8View = 24,
}

struct EncodedType<'a> {
    kind: IpcType,
    table: Table,
    children: Children<'a>,
}

fn encode_field(builder: &mut FlatBufferBuilder<'_>, field: &Field) -> Table {
    let name = builder.create_string(field.name());
    let field_type = encode_type(builder, field.data_type());
    let dictionary = match field.data_type() {
        DataType::Dictionary(index, _) => Some(encode_dictionary(builder, field, index)),
        _ => None,
    };
    let table = builder.start_table();
    // Preserve the V1 IPC writer's slot insertion order, including defaults.
    builder.push_slot_always(4, name);
    if let Some(dictionary) = dictionary {
        builder.push_slot_always(12, dictionary);
    }
    builder.push_slot(8, field_type.kind as u8, 0);
    builder.push_slot(6, field.is_nullable(), false);
    builder.push_slot_always(14, field_type.children);
    builder.push_slot_always(10, field_type.table);
    builder.end_table(table)
}

// The V1 physical schema fence is a frozen published digest and must read dictionary IDs.
#[allow(deprecated)]
fn encode_dictionary(
    builder: &mut FlatBufferBuilder<'_>,
    field: &Field,
    index: &DataType,
) -> Table {
    let index = integer_table(builder, index);
    let table = builder.start_table();
    builder.push_slot(4, field.dict_id().expect("Dictionary must have ID"), 0_i64);
    builder.push_slot_always(6, index);
    builder.push_slot(
        8,
        field
            .dict_is_ordered()
            .expect("Dictionary must have ordered flag"),
        false,
    );
    builder.end_table(table)
}

fn integer_table(builder: &mut FlatBufferBuilder<'_>, data_type: &DataType) -> Table {
    use DataType::*;
    let table = builder.start_table();
    builder.push_slot(6, matches!(data_type, Int8 | Int16 | Int32 | Int64), false);
    let bits = match data_type {
        Int8 | UInt8 => 8_i32,
        Int16 | UInt16 => 16,
        Int32 | UInt32 => 32,
        Int64 | UInt64 => 64,
        // The original IPC dictionary int builder omitted invalid index slots.
        // Valid Arrow schemas only admit integral keys.
        _ => 0,
    };
    builder.push_slot(4, bits, 0);
    builder.end_table(table)
}

fn empty_table(builder: &mut FlatBufferBuilder<'_>) -> Table {
    let table = builder.start_table();
    builder.end_table(table)
}

fn empty_children<'a>(builder: &mut FlatBufferBuilder<'a>) -> Children<'a> {
    builder.create_vector::<Table>(&[])
}

fn time_unit(unit: &TimeUnit) -> i16 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

fn encode_type<'a>(builder: &mut FlatBufferBuilder<'a>, data_type: &DataType) -> EncodedType<'a> {
    use DataType::*;
    // A primitive field has an explicit empty child vector, never a null one.
    let primitive = match data_type {
        Null => Some(IpcType::Null),
        Boolean => Some(IpcType::Bool),
        Binary => Some(IpcType::Binary),
        LargeBinary => Some(IpcType::LargeBinary),
        BinaryView => Some(IpcType::BinaryView),
        Utf8 => Some(IpcType::Utf8),
        LargeUtf8 => Some(IpcType::LargeUtf8),
        Utf8View => Some(IpcType::Utf8View),
        _ => None,
    };
    if let Some(kind) = primitive {
        return EncodedType {
            kind,
            table: empty_table(builder),
            children: empty_children(builder),
        };
    }
    let (kind, table, children) = match data_type {
        Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 => {
            // V1 constructs this child vector BEFORE the primitive type table.
            let children = empty_children(builder);
            (IpcType::Int, integer_table(builder, data_type), children)
        }
        Float16 | Float32 | Float64 => {
            let children = empty_children(builder);
            let table = builder.start_table();
            let precision = match data_type {
                Float16 => 0_i16,
                Float32 => 1,
                _ => 2,
            };
            builder.push_slot(4, precision, 0);
            (IpcType::FloatingPoint, builder.end_table(table), children)
        }
        FixedSizeBinary(length) => {
            let table = builder.start_table();
            builder.push_slot(4, *length, 0);
            (
                IpcType::FixedSizeBinary,
                builder.end_table(table),
                empty_children(builder),
            )
        }
        Date32 | Date64 => {
            let table = builder.start_table();
            builder.push_slot(
                4,
                if matches!(data_type, Date32) {
                    0_i16
                } else {
                    1
                },
                1,
            );
            (
                IpcType::Date,
                builder.end_table(table),
                empty_children(builder),
            )
        }
        Time32(unit) | Time64(unit) => {
            let table = builder.start_table();
            builder.push_slot(6, if time_unit(unit) <= 1 { 32_i32 } else { 64 }, 32);
            builder.push_slot(4, time_unit(unit), 1);
            (
                IpcType::Time,
                builder.end_table(table),
                empty_children(builder),
            )
        }
        Timestamp(unit, zone) => {
            let zone = zone.as_deref().unwrap_or_default();
            // V1 includes creation of the empty string even when no slot uses it.
            let zone_offset = builder.create_string(zone);
            let table = builder.start_table();
            builder.push_slot(4, time_unit(unit), 0);
            if !zone.is_empty() {
                builder.push_slot_always(6, zone_offset);
            }
            (
                IpcType::Timestamp,
                builder.end_table(table),
                empty_children(builder),
            )
        }
        Interval(unit) => {
            let value = match unit {
                IntervalUnit::YearMonth => 0_i16,
                IntervalUnit::DayTime => 1,
                IntervalUnit::MonthDayNano => 2,
            };
            let table = builder.start_table();
            builder.push_slot(4, value, 0);
            (
                IpcType::Interval,
                builder.end_table(table),
                empty_children(builder),
            )
        }
        Duration(unit) => {
            let table = builder.start_table();
            builder.push_slot(4, time_unit(unit), 1);
            (
                IpcType::Duration,
                builder.end_table(table),
                empty_children(builder),
            )
        }
        List(field) | LargeList(field) => {
            let child = encode_field(builder, field);
            let kind = if matches!(data_type, List(_)) {
                IpcType::List
            } else {
                IpcType::LargeList
            };
            (kind, empty_table(builder), builder.create_vector(&[child]))
        }
        FixedSizeList(field, size) => {
            let child = encode_field(builder, field);
            let table = builder.start_table();
            builder.push_slot(4, *size, 0);
            (
                IpcType::FixedSizeList,
                builder.end_table(table),
                builder.create_vector(&[child]),
            )
        }
        Struct(fields) => {
            let children = fields
                .iter()
                .map(|field| encode_field(builder, field))
                .collect::<Vec<_>>();
            (
                IpcType::Struct,
                empty_table(builder),
                builder.create_vector(&children),
            )
        }
        RunEndEncoded(run_ends, values) => {
            let children = [
                encode_field(builder, run_ends),
                encode_field(builder, values),
            ];
            (
                IpcType::RunEndEncoded,
                empty_table(builder),
                builder.create_vector(&children),
            )
        }
        Map(field, sorted) => {
            let child = encode_field(builder, field);
            let table = builder.start_table();
            builder.push_slot(4, *sorted, false);
            (
                IpcType::Map,
                builder.end_table(table),
                builder.create_vector(&[child]),
            )
        }
        Dictionary(_, value) => return encode_type(builder, value),
        Decimal128(precision, scale) | Decimal256(precision, scale) => {
            let table = builder.start_table();
            builder.push_slot(4, i32::from(*precision), 0);
            builder.push_slot(6, i32::from(*scale), 0);
            builder.push_slot(
                8,
                if matches!(data_type, Decimal128(_, _)) {
                    128_i32
                } else {
                    256
                },
                128,
            );
            (
                IpcType::Decimal,
                builder.end_table(table),
                empty_children(builder),
            )
        }
        Union(fields, mode) => {
            let children = fields
                .iter()
                .map(|(_, field)| encode_field(builder, field))
                .collect::<Vec<_>>();
            let ids = fields
                .iter()
                .map(|(id, _)| i32::from(id))
                .collect::<Vec<_>>();
            let ids = builder.create_vector(&ids);
            let table = builder.start_table();
            builder.push_slot(
                4,
                if matches!(mode, UnionMode::Sparse) {
                    0_i16
                } else {
                    1
                },
                0,
            );
            builder.push_slot_always(6, ids);
            (
                IpcType::Union,
                builder.end_table(table),
                builder.create_vector(&children),
            )
        }
        // Apache Arrow 53 cannot encode these two types; keeping the V1
        // rejection is preferable to minting a digest never accepted by V1.
        ListView(_) | LargeListView(_) => {
            panic!("ListView and LargeListView have no V1 schema fingerprint")
        }
        _ => unreachable!("primitive types handled above"),
    };
    EncodedType {
        kind,
        table,
        children,
    }
}
