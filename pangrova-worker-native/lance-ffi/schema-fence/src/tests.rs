use super::*;
use arrow_schema::{Fields, UnionFields};
use std::collections::HashMap;
use std::sync::Arc;

// Independent oracle: the exact production V1 normalizer used before the
// schema-only encoder was extracted, followed by official Arrow IPC 53.4.1.
fn normalize_schema_field(field: &Field) -> Field {
    field
        .clone()
        .with_data_type(normalize_schema_type(field.data_type()))
        .with_metadata(HashMap::new())
}

fn normalize_schema_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::List(field) => DataType::List(Arc::new(normalize_schema_field(field))),
        DataType::ListView(field) => DataType::ListView(Arc::new(normalize_schema_field(field))),
        DataType::FixedSizeList(field, size) => {
            DataType::FixedSizeList(Arc::new(normalize_schema_field(field)), *size)
        }
        DataType::LargeList(field) => DataType::LargeList(Arc::new(normalize_schema_field(field))),
        DataType::LargeListView(field) => {
            DataType::LargeListView(Arc::new(normalize_schema_field(field)))
        }
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| Arc::new(normalize_schema_field(field)))
                .collect(),
        ),
        DataType::Union(fields, mode) => {
            let normalized: Vec<(i8, Arc<Field>)> = fields
                .iter()
                .map(|(id, field)| (id, Arc::new(normalize_schema_field(field))))
                .collect();
            let type_ids: Vec<i8> = normalized.iter().map(|(id, _)| *id).collect();
            DataType::Union(
                UnionFields::new(type_ids, normalized.into_iter().map(|(_, field)| field)),
                *mode,
            )
        }
        DataType::Dictionary(key, value) => DataType::Dictionary(
            Box::new(normalize_schema_type(key)),
            Box::new(normalize_schema_type(value)),
        ),
        DataType::Map(field, sorted) => {
            DataType::Map(Arc::new(normalize_schema_field(field)), *sorted)
        }
        DataType::RunEndEncoded(run_ends, values) => DataType::RunEndEncoded(
            Arc::new(normalize_schema_field(run_ends)),
            Arc::new(normalize_schema_field(values)),
        ),
        primitive => primitive.clone(),
    }
}

fn sdk_reference(schema: &Schema) -> Vec<u8> {
    let normalized = Schema::new(
        schema
            .fields()
            .iter()
            .map(|field| Arc::new(normalize_schema_field(field)))
            .collect::<Vec<_>>(),
    );
    let mut dictionaries = arrow_ipc::writer::DictionaryTracker::new(false);
    let encoded = arrow_ipc::writer::IpcDataGenerator::default()
        .schema_to_bytes_with_dictionary_tracker(
            &normalized,
            &mut dictionaries,
            &arrow_ipc::writer::IpcWriteOptions::default(),
        );
    encoded.ipc_message
}

fn leaf(name: &str, data_type: DataType, nullable: bool) -> Field {
    Field::new(name, data_type, nullable).with_metadata(HashMap::from([(
        "ignored-transport".to_owned(),
        "hint".to_owned(),
    )]))
}

fn dictionary(name: &str, index: DataType, value: DataType, id: i64, ordered: bool) -> Field {
    Field::new_dict(
        name,
        DataType::Dictionary(Box::new(index), Box::new(value)),
        true,
        id,
        ordered,
    )
}

fn corpus() -> Vec<(&'static str, Schema)> {
    use DataType::*;
    let leaf_ref = |name, ty, nullable| Arc::new(leaf(name, ty, nullable));
    let primitives = vec![
        Null,
        Boolean,
        Int8,
        Int16,
        Int32,
        Int64,
        UInt8,
        UInt16,
        UInt32,
        UInt64,
        Float16,
        Float32,
        Float64,
        Utf8,
        LargeUtf8,
        Utf8View,
        Binary,
        LargeBinary,
        BinaryView,
        FixedSizeBinary(16),
        FixedSizeBinary(0),
        Date32,
        Date64,
        Decimal128(31, 9),
        Decimal128(38, -5),
        Decimal256(76, 17),
        Time32(TimeUnit::Second),
        Time32(TimeUnit::Millisecond),
        Time64(TimeUnit::Microsecond),
        Time64(TimeUnit::Nanosecond),
        Timestamp(TimeUnit::Second, None),
        Timestamp(TimeUnit::Millisecond, Some("".into())),
        Timestamp(TimeUnit::Microsecond, Some("Asia/Shanghai".into())),
        Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
        Interval(IntervalUnit::YearMonth),
        Interval(IntervalUnit::DayTime),
        Interval(IntervalUnit::MonthDayNano),
        Duration(TimeUnit::Second),
        Duration(TimeUnit::Millisecond),
        Duration(TimeUnit::Microsecond),
        Duration(TimeUnit::Nanosecond),
    ];
    let primitive_fields = primitives
        .iter()
        .enumerate()
        .map(|(i, ty)| leaf(&format!("type-{i}"), ty.clone(), i % 2 == 0))
        .collect::<Vec<_>>();

    let map_fields: Fields = vec![leaf("key", Utf8, false), leaf("value", Int64, true)].into();
    let nested = vec![
        leaf("list", List(leaf_ref("element", Int64, true)), true),
        leaf(
            "large-list",
            LargeList(leaf_ref("item", Binary, false)),
            false,
        ),
        leaf(
            "embedding",
            FixedSizeList(leaf_ref("item", Float32, false), 768),
            true,
        ),
        leaf("empty-struct", Struct(Fields::empty()), true),
        leaf(
            "document",
            Struct(
                vec![
                    leaf("name", Utf8, true),
                    leaf(
                        "nested-list",
                        List(leaf_ref(
                            "element",
                            Struct(
                                vec![
                                    leaf("decimal", Decimal128(31, 9), true),
                                    leaf("nullable", Boolean, true),
                                ]
                                .into(),
                            ),
                            true,
                        )),
                        false,
                    ),
                ]
                .into(),
            ),
            true,
        ),
        leaf(
            "sorted-map",
            Map(leaf_ref("entries", Struct(map_fields.clone()), false), true),
            true,
        ),
        leaf(
            "unordered-map",
            Map(leaf_ref("entries", Struct(map_fields), false), false),
            true,
        ),
        leaf(
            "dense-union",
            Union(
                UnionFields::new(
                    [2, 9],
                    [leaf("number", Int64, false), leaf("text", Utf8, true)],
                ),
                UnionMode::Dense,
            ),
            true,
        ),
        leaf(
            "sparse-union",
            Union(
                UnionFields::new(
                    [5, 8],
                    [leaf("number", Int32, true), leaf("text", Binary, true)],
                ),
                UnionMode::Sparse,
            ),
            false,
        ),
        leaf(
            "run-end",
            RunEndEncoded(
                leaf_ref("run_ends", Int16, false),
                leaf_ref("values", Utf8, true),
            ),
            true,
        ),
    ];
    let dictionaries = vec![
        dictionary("zero-a", Int8, Utf8, 0, false),
        dictionary("zero-b", UInt16, LargeUtf8, 0, false),
        dictionary("ordered", Int32, Binary, 17, true),
        dictionary("negative", UInt64, FixedSizeBinary(4), -7, false),
        leaf(
            "list-dictionary",
            List(Arc::new(dictionary("item", Int16, Utf8, 1234, true))),
            true,
        ),
        dictionary(
            "dictionary-struct",
            Int64,
            Struct(
                vec![
                    dictionary("nested-dictionary", UInt8, Utf8, 19, false),
                    leaf("value", Decimal128(31, 9), true),
                ]
                .into(),
            ),
            88,
            false,
        ),
    ];
    vec![
        ("empty", Schema::empty()),
        ("id", Schema::new(vec![Field::new("id", Int64, false)])),
        ("primitive-types", Schema::new(primitive_fields)),
        ("nested-types", Schema::new(nested)),
        ("legacy-dictionary-ids", Schema::new(dictionaries)),
        (
            "metadata",
            Schema::new_with_metadata(
                vec![leaf("id", Int64, false)],
                HashMap::from([("ignored-schema".to_owned(), "hint".to_owned())]),
            ),
        ),
    ]
}

#[test]
fn official_arrow53_wire_matches_every_legacy_encodable_type() {
    let expected_sha256 = [
        (
            "empty",
            "8cb5c22d0819e0d9e945506693746c3d5e829ea0f3c0fd83b61002d71f57a062",
        ),
        (
            "id",
            "f5ec7d1b9450836a07119c2c1e6735acc873588ad38278d38a8a9a8d02efa3a1",
        ),
        (
            "primitive-types",
            "c22ac1a54deef9fe85f14e642315daf9b78426565ad849507242669a0498b31c",
        ),
        (
            "nested-types",
            "1879fd8a36b34571eb406ab326dfd97b84e7b2f1f3692db68a6859c78c298417",
        ),
        (
            "legacy-dictionary-ids",
            "c48100b5bc2049d56a932d80608640366e9c983d46bb48a4400a199970016660",
        ),
        (
            "metadata",
            "f5ec7d1b9450836a07119c2c1e6735acc873588ad38278d38a8a9a8d02efa3a1",
        ),
    ];
    for ((name, schema), (golden_name, golden)) in corpus().into_iter().zip(expected_sha256) {
        assert_eq!(name, golden_name);
        let expected = sdk_reference(&schema);
        let actual = encode(&schema);
        assert_eq!(actual, expected, "V1 exact IPC bytes changed for {name}");
        assert_eq!(
            fingerprint(&schema),
            <[u8; 32]>::from(Sha256::digest(&expected))
        );
        assert_eq!(format!("{:x}", Sha256::digest(&actual)), golden, "{name}");
    }
}

#[test]
fn dictionary_ids_and_order_are_part_of_the_historical_digest() {
    let schema = Schema::new(vec![
        dictionary("a", DataType::Int32, DataType::Utf8, 0, false),
        dictionary("b", DataType::Int32, DataType::Utf8, 0, false),
    ]);
    let sequential = Schema::new(vec![
        dictionary("a", DataType::Int32, DataType::Utf8, 0, false),
        dictionary("b", DataType::Int32, DataType::Utf8, 1, false),
    ]);
    let ordered = Schema::new(vec![
        dictionary("a", DataType::Int32, DataType::Utf8, 0, false),
        dictionary("b", DataType::Int32, DataType::Utf8, 0, true),
    ]);
    assert_ne!(fingerprint(&schema), fingerprint(&sequential));
    assert_ne!(fingerprint(&schema), fingerprint(&ordered));
    assert_eq!(encode(&schema), sdk_reference(&schema));

    let dtype = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    let default_ids = Schema::new(vec![
        Field::new("a", dtype.clone(), false),
        Field::new("b", dtype, false),
    ]);
    assert_eq!(encode(&default_ids), sdk_reference(&default_ids));
    println!(
        "default-dictionary-V1: {:x}",
        Sha256::digest(encode(&default_ids))
    );
}

#[test]
fn real_arrow58_c_schema_is_borrowed_and_uses_legacy_fingerprint() {
    use arrow_schema_modern::{
        ffi::FFI_ArrowSchema, DataType as ModernType, Field as ModernField, Schema as ModernSchema,
    };

    let modern = ModernSchema::new(vec![
        ModernField::new("id", ModernType::Int64, false),
        ModernField::new(
            "embedding",
            ModernType::FixedSizeList(
                Arc::new(ModernField::new("item", ModernType::Float32, false)),
                768,
            ),
            true,
        ),
        ModernField::new("price", ModernType::Decimal128(31, 9), true),
        ModernField::new(
            "labels",
            ModernType::Dictionary(Box::new(ModernType::Int32), Box::new(ModernType::Utf8)),
            true,
        ),
        ModernField::new(
            "timestamp",
            ModernType::Timestamp(
                arrow_schema_modern::TimeUnit::Microsecond,
                Some("Asia/Shanghai".into()),
            ),
            true,
        ),
    ]);
    let expected = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "embedding",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, false)), 768),
            true,
        ),
        Field::new("price", DataType::Decimal128(31, 9), true),
        Field::new(
            "labels",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Microsecond, Some("Asia/Shanghai".into())),
            true,
        ),
    ]);
    let exported = FFI_ArrowSchema::try_from(&modern).unwrap();
    assert_eq!(
        std::mem::size_of::<FFI_ArrowSchema>(),
        std::mem::size_of::<arrow_schema::ffi::FFI_ArrowSchema>()
    );
    assert_eq!(
        std::mem::align_of::<FFI_ArrowSchema>(),
        std::mem::align_of::<arrow_schema::ffi::FFI_ArrowSchema>()
    );
    let wire = std::ptr::from_ref(&exported).cast();
    for _ in 0..3 {
        let imported = unsafe { import_c_schema(wire) }.unwrap();
        assert_eq!(imported, expected);
        assert_eq!(fingerprint(&imported), fingerprint(&expected));
        assert_eq!(encode(&imported), sdk_reference(&expected));
    }
    // The same borrowed handle remains owned and readable by its original SDK.
    assert_eq!(ModernSchema::try_from(&exported).unwrap(), modern);
    drop(exported);
    assert!(unsafe { import_c_schema(std::ptr::null()) }.is_err());
}

#[test]
fn unsupported_new_decimal_cannot_be_mistaken_for_old_schema() {
    use arrow_schema_modern::{ffi::FFI_ArrowSchema, DataType, Field, Schema};
    let modern = Schema::new(vec![Field::new(
        "new-type",
        DataType::Decimal32(8, 2),
        true,
    )]);
    let exported = FFI_ArrowSchema::try_from(&modern).unwrap();
    assert!(unsafe { import_c_schema(std::ptr::from_ref(&exported).cast()) }.is_err());
    assert_eq!(Schema::try_from(&exported).unwrap(), modern);
}

#[test]
fn legacy_codecs_never_mint_list_view_fingerprints() {
    let view = Schema::new(vec![Field::new(
        "view",
        DataType::ListView(Arc::new(Field::new("item", DataType::Int32, false))),
        true,
    )]);
    assert!(try_fingerprint(&view).is_err());
    assert!(std::panic::catch_unwind(|| fingerprint(&view)).is_err());
    assert!(std::panic::catch_unwind(|| sdk_reference(&view)).is_err());
}
