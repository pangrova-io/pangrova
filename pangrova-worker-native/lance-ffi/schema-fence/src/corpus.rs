//! Fixed schema inputs and exact original published Arrow 53 oracle digests.
use arrow_schema::{DataType, Field, Fields, IntervalUnit, Schema, TimeUnit, UnionFields, UnionMode};
use std::{collections::HashMap, sync::Arc};

pub(super) const EXPECTED_SHA256: [(&str, &str); 6] = [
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
fn leaf(name: &str, data_type: DataType, nullable: bool) -> Field {
    Field::new(name, data_type, nullable).with_metadata(HashMap::from([(
        "ignored-transport".to_owned(),
        "hint".to_owned(),
    )]))
}

pub(super) fn dictionary(name: &str, index: DataType, value: DataType, id: i64, ordered: bool) -> Field {
    Field::new_dict(
        name,
        DataType::Dictionary(Box::new(index), Box::new(value)),
        true,
        id,
        ordered,
    )
}

pub(super) fn corpus() -> Vec<(&'static str, Schema)> {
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
                [
                    (2, Arc::new(leaf("number", Int64, false))),
                    (9, Arc::new(leaf("text", Utf8, true))),
                ].into_iter().collect::<UnionFields>(),
                UnionMode::Dense,
            ),
            true,
        ),
        leaf(
            "sparse-union",
            Union(
                [
                    (5, Arc::new(leaf("number", Int32, true))),
                    (8, Arc::new(leaf("text", Binary, true))),
                ].into_iter().collect::<UnionFields>(),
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
