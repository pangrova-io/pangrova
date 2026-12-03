//! Format semantics that the legacy schema fingerprint must never normalize into an ordinary struct.
//! This recognizes the upstream Blob v2 declaration without claiming the pinned 0.20 SDK can read it.
use arrow_schema::{DataType, Field, Fields, Schema};
use std::collections::HashMap;

const EXTENSION_METADATA_KEY: &str = "ARROW:extension:name";
const BLOB_V2_EXTENSION: &str = "lance.blob.v2";
const MANAGED_POLICY: &str = "lance.blob.managed";
const LEGACY_BLOB: &str = "lance-encoding:blob";
const STORAGE_CLASS: &str = "lance-schema:storage-class";
const PLACEMENT_PREFIX: &str = "lance-encoding:blob-";
const MAX_SCHEMA_NESTING: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LogicalBlobShape {
    WholeObject,
    Ranged,
}

#[derive(Clone, Copy)]
enum PinnedRoute {
    ManagedDataset,
    PhysicalFile,
}

fn logical_blob_shape(field: &Field) -> Result<Option<LogicalBlobShape>, String> {
    match field
        .metadata()
        .get(EXTENSION_METADATA_KEY)
        .map(String::as_str)
    {
        Some(BLOB_V2_EXTENSION) => {}
        Some(extension) if extension.starts_with("lance.blob.") => {
            return Err(format!(
                "Unsupported Lance blob extension on column '{}'",
                field.name()
            ));
        }
        _ => return Ok(None),
    }
    let DataType::Struct(children) = field.data_type() else {
        return Err(format!(
            "Lance blob v2 column '{}' must be a logical struct",
            field.name()
        ));
    };
    if !(children.len() == 2 || children.len() == 4)
        || !field_type(&children[0], "data", &DataType::LargeBinary)
        || !children[0].is_nullable()
        || !field_type(&children[1], "uri", &DataType::Utf8)
        || !children[1].is_nullable()
    {
        return Err(format!(
            "Lance blob v2 column '{}' requires ordered nullable data:LargeBinary and uri:Utf8",
            field.name()
        ));
    }
    if children.len() == 2 {
        return Ok(Some(LogicalBlobShape::WholeObject));
    }
    if !field_type(&children[2], "position", &DataType::UInt64)
        || !field_type(&children[3], "size", &DataType::UInt64)
    {
        return Err(format!(
            "Lance blob v2 column '{}' requires ordered UInt64 position and size",
            field.name()
        ));
    }
    // The upstream contract accepts either nullability for the two range children.
    Ok(Some(LogicalBlobShape::Ranged))
}

fn field_type(field: &Field, name: &str, data_type: &DataType) -> bool {
    field.name() == name && field.data_type() == data_type
}

fn is_v2_descriptor(children: &Fields) -> bool {
    children.len() == 5
        && field_type(&children[0], "kind", &DataType::UInt8)
        && field_type(&children[1], "position", &DataType::UInt64)
        && field_type(&children[2], "size", &DataType::UInt64)
        && field_type(&children[3], "blob_id", &DataType::UInt32)
        && field_type(&children[4], "blob_uri", &DataType::Utf8)
}

fn require_schema_policy(metadata: &HashMap<String, String>) -> Result<(), String> {
    if metadata
        .keys()
        .any(|key| key.starts_with("lance.blob.") && key != MANAGED_POLICY)
    {
        return Err("Unsupported Lance blob schema policy".into());
    }
    if let Some(policy) = metadata.get(MANAGED_POLICY) {
        match policy.as_str() {
            "false" => {}
            "true" => {
                return Err("Lance managed blob v2 storage requires a qualified newer SDK".into())
            }
            _ => return Err("Invalid Lance managed blob storage policy".into()),
        }
    }
    Ok(())
}

fn require_field(field: &Field, route: PinnedRoute, depth: usize) -> Result<(), String> {
    if let Some(shape) = logical_blob_shape(field)? {
        return Err(format!(
            "Lance blob v2 column '{}' ({shape:?}) requires a qualified format 2.2+ SDK",
            field.name()
        ));
    }
    let metadata = field.metadata();
    if metadata.keys().any(|key| key.starts_with("lance.blob.")) {
        return Err("Lance blob storage policy belongs to the table schema, not a field".into());
    }
    if metadata.keys().any(|key| key.starts_with(PLACEMENT_PREFIX)) {
        return Err(format!(
            "Lance blob placement metadata on column '{}' is unsupported by the pinned SDK",
            field.name()
        ));
    }
    // In 0.20 the encoder uses presence (not the value) of its legacy blob key.
    // A tagged modern physical descriptor is never an ordinary SQL struct.
    if let DataType::Struct(children) = field.data_type() {
        if metadata.contains_key(LEGACY_BLOB) {
            let reason = if is_v2_descriptor(children) {
                "Lance blob v2 physical descriptor"
            } else {
                "Unqualified Lance blob-marked struct"
            };
            return Err(format!(
                "{reason} on column '{}' is not supported by the pinned SDK",
                field.name()
            ));
        }
    }
    // Preserve the independent legacy physical-file route; managed dataset object inventory has
    // no authority for legacy blob sidecars/storage-class objects.
    if matches!(route, PinnedRoute::ManagedDataset)
        && (metadata.contains_key(LEGACY_BLOB)
            || metadata
                .get(STORAGE_CLASS)
                .is_some_and(|value| value == "blob"))
    {
        return Err(format!(
            "Managed dataset column '{}' has unqualified legacy blob storage",
            field.name()
        ));
    }
    require_type(field.data_type(), route, depth)
}

fn require_type(data_type: &DataType, route: PinnedRoute, depth: usize) -> Result<(), String> {
    if depth >= MAX_SCHEMA_NESTING {
        return Err("Lance schema nesting exceeds the qualified bound".into());
    }
    let next = depth + 1;
    match data_type {
        DataType::List(field)
        | DataType::ListView(field)
        | DataType::LargeList(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => require_field(field, route, next),
        DataType::Struct(children) => {
            for field in children {
                require_field(field, route, next)?;
            }
            Ok(())
        }
        DataType::Union(fields, _) => {
            for (_, field) in fields.iter() {
                require_field(field, route, next)?;
            }
            Ok(())
        }
        DataType::Dictionary(key, value) => {
            require_type(key, route, next)?;
            require_type(value, route, next)
        }
        DataType::RunEndEncoded(run_ends, values) => {
            require_field(run_ends, route, next)?;
            require_field(values, route, next)
        }
        _ => Ok(()),
    }
}

fn require_schema(schema: &Schema, route: PinnedRoute) -> Result<(), String> {
    require_schema_policy(schema.metadata())?;
    for field in schema.fields() {
        require_field(field, route, 0)?;
    }
    Ok(())
}

/// Managed SQL/Dataset publication cannot account for legacy blob objects or Blob v2.
pub(crate) fn require_managed_dataset_schema(schema: &Schema) -> Result<(), String> {
    require_schema(schema, PinnedRoute::ManagedDataset)
}

/// The old physical-file route must not accept a semantic modern Blob v2 declaration as plain data.
pub(crate) fn require_physical_file_schema(schema: &Schema) -> Result<(), String> {
    require_schema(schema, PinnedRoute::PhysicalFile)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn logical_blob(ranged: bool) -> Field {
        let mut children = vec![
            Field::new("data", DataType::LargeBinary, true),
            Field::new("uri", DataType::Utf8, true),
        ];
        if ranged {
            children.push(Field::new("position", DataType::UInt64, false));
            children.push(Field::new("size", DataType::UInt64, true));
        }
        Field::new("payload", DataType::Struct(children.into()), true).with_metadata(HashMap::from(
            [(EXTENSION_METADATA_KEY.into(), BLOB_V2_EXTENSION.into())],
        ))
    }

    #[test]
    fn valid_logical_shapes_are_recognized_but_never_admitted_by_the_pinned_routes() {
        for (field, shape) in [
            (logical_blob(false), LogicalBlobShape::WholeObject),
            (logical_blob(true), LogicalBlobShape::Ranged),
        ] {
            assert_eq!(logical_blob_shape(&field).unwrap(), Some(shape));
            let plain = field.clone().with_metadata(HashMap::new());
            // An ordinary struct with exactly the same layout is still a legitimate SQL value.
            assert!(require_managed_dataset_schema(&Schema::new(vec![plain.clone()])).is_ok());
            assert!(require_physical_file_schema(&Schema::new(vec![plain])).is_ok());
            let schema = Schema::new(vec![field]);
            assert!(require_managed_dataset_schema(&schema)
                .unwrap_err()
                .contains("2.2+"));
            assert!(require_physical_file_schema(&schema)
                .unwrap_err()
                .contains("2.2+"));
        }
    }

    #[test]
    fn malformed_modern_schema_and_unknown_blob_extension_are_rejected() {
        let invalid = Field::new(
            "payload",
            DataType::Struct(
                vec![
                    Field::new("uri", DataType::Utf8, true),
                    Field::new("data", DataType::LargeBinary, true),
                ]
                .into(),
            ),
            true,
        )
        .with_metadata(HashMap::from([(
            EXTENSION_METADATA_KEY.into(),
            BLOB_V2_EXTENSION.into(),
        )]));
        assert!(logical_blob_shape(&invalid)
            .unwrap_err()
            .contains("ordered nullable"));
        let wrong_range = Field::new(
            "payload",
            DataType::Struct(
                vec![
                    Field::new("data", DataType::LargeBinary, true),
                    Field::new("uri", DataType::Utf8, true),
                    Field::new("position", DataType::Int64, true),
                    Field::new("size", DataType::UInt64, true),
                ]
                .into(),
            ),
            true,
        )
        .with_metadata(HashMap::from([(
            EXTENSION_METADATA_KEY.into(),
            BLOB_V2_EXTENSION.into(),
        )]));
        assert!(logical_blob_shape(&wrong_range)
            .unwrap_err()
            .contains("UInt64"));
        let unknown = logical_blob(false).with_metadata(HashMap::from([(
            EXTENSION_METADATA_KEY.into(),
            "lance.blob.v3".into(),
        )]));
        assert!(require_managed_dataset_schema(&Schema::new(vec![unknown])).is_err());
    }

    #[test]
    fn nested_semantics_and_managed_layout_policy_cannot_disappear_into_a_schema_fence() {
        let nested = Field::new("outer", DataType::List(Arc::new(logical_blob(true))), true);
        assert!(require_managed_dataset_schema(&Schema::new(vec![nested.clone()])).is_err());
        assert!(require_physical_file_schema(&Schema::new(vec![nested])).is_err());
        let ordinary = vec![Field::new("key", DataType::Int64, false)];
        let managed = Schema::new_with_metadata(
            ordinary.clone(),
            HashMap::from([(MANAGED_POLICY.into(), "true".into())]),
        );
        assert!(require_managed_dataset_schema(&managed)
            .unwrap_err()
            .contains("newer SDK"));
        assert!(require_physical_file_schema(&managed).is_err());
        let disabled = Schema::new_with_metadata(
            ordinary,
            HashMap::from([(MANAGED_POLICY.into(), "false".into())]),
        );
        assert!(require_managed_dataset_schema(&disabled).is_ok());
        let invalid = Schema::new_with_metadata(
            vec![Field::new("key", DataType::Int64, false)],
            HashMap::from([(MANAGED_POLICY.into(), "maybe".into())]),
        );
        assert!(require_managed_dataset_schema(&invalid).is_err());
    }

    #[test]
    fn nested_metadata_validation_is_bounded() {
        let mut field = Field::new("leaf", DataType::Int64, false);
        for _ in 0..MAX_SCHEMA_NESTING {
            field = Field::new("items", DataType::List(Arc::new(field)), true);
        }
        assert!(require_managed_dataset_schema(&Schema::new(vec![field]))
            .unwrap_err()
            .contains("nesting exceeds"));
    }

    #[test]
    fn legacy_blob_presence_is_not_plain_managed_binary_but_old_physical_shape_stays_unchanged() {
        for value in ["true", "false"] {
            let field = Field::new("payload", DataType::LargeBinary, true)
                .with_metadata(HashMap::from([(LEGACY_BLOB.into(), value.into())]));
            assert!(
                require_managed_dataset_schema(&Schema::new(vec![field.clone()]))
                    .unwrap_err()
                    .contains("legacy blob")
            );
            assert!(require_physical_file_schema(&Schema::new(vec![field])).is_ok());
        }
    }

    #[test]
    fn physical_descriptor_metadata_is_not_an_ordinary_struct() {
        let descriptor = Field::new(
            "payload",
            DataType::Struct(
                vec![
                    Field::new("kind", DataType::UInt8, false),
                    Field::new("position", DataType::UInt64, false),
                    Field::new("size", DataType::UInt64, false),
                    Field::new("blob_id", DataType::UInt32, false),
                    Field::new("blob_uri", DataType::Utf8, false),
                ]
                .into(),
            ),
            true,
        );
        assert!(require_physical_file_schema(&Schema::new(vec![descriptor.clone()])).is_ok());
        let tagged = descriptor.with_metadata(HashMap::from([
            (LEGACY_BLOB.into(), "true".into()),
            ("lance-encoding:packed".into(), "true".into()),
        ]));
        assert!(
            require_physical_file_schema(&Schema::new(vec![tagged.clone()]))
                .unwrap_err()
                .contains("physical descriptor")
        );
        assert!(require_managed_dataset_schema(&Schema::new(vec![tagged])).is_err());
    }

    #[test]
    fn actual_pinned_lance_core_schema_conversion_retains_blob_metadata() {
        let input = Schema::new(vec![logical_blob(true)]);
        // 0.20 accepts this logical struct shape; its type declaration alone does not establish
        // modern Blob v2 descriptor handling. Pinned round-trip still exposes metadata to our guard.
        let sdk = lance_core::datatypes::Schema::try_from(&input).unwrap();
        let actual: Schema = (&sdk).into();
        assert_eq!(
            logical_blob_shape(actual.field(0)).unwrap(),
            Some(LogicalBlobShape::Ranged)
        );
        assert!(require_managed_dataset_schema(&actual).is_err());
        assert!(require_physical_file_schema(&actual).is_err());
    }
}
