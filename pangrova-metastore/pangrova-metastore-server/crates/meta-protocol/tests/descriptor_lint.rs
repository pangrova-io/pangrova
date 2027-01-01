//! Descriptor lint for the shared Meta v1 protobuf schema.
#![cfg(feature = "rpc")]

const DESCRIPTOR: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/meta-v1.descriptor"));

#[derive(Clone, PartialEq, ::prost::Message)]
struct FileDescriptorSet {
    #[prost(message, repeated, tag = "1")]
    file: Vec<FileDescriptorProto>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct FileDescriptorProto {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(message, repeated, tag = "4")]
    message_type: Vec<DescriptorProto>,
    #[prost(message, repeated, tag = "5")]
    enum_type: Vec<EnumDescriptorProto>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct DescriptorProto {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(message, repeated, tag = "2")]
    field: Vec<FieldDescriptorProto>,
    #[prost(message, repeated, tag = "3")]
    nested_type: Vec<DescriptorProto>,
    #[prost(message, repeated, tag = "9")]
    reserved_range: Vec<ReservedRange>,
    #[prost(string, repeated, tag = "10")]
    reserved_name: Vec<String>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct FieldDescriptorProto {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(int32, tag = "3")]
    number: i32,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct ReservedRange {
    #[prost(int32, tag = "1")]
    start: i32,
    #[prost(int32, tag = "2")]
    end: i32,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct EnumDescriptorProto {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(message, repeated, tag = "2")]
    value: Vec<EnumValueDescriptorProto>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct EnumValueDescriptorProto {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(int32, tag = "2")]
    number: i32,
}

fn descriptor() -> FileDescriptorSet {
    prost::Message::decode(DESCRIPTOR).expect("valid Meta v1 file descriptor set")
}

fn is_reserved(ranges: &[ReservedRange], number: i32) -> bool {
    ranges
        .iter()
        .any(|range| range.start <= number && number < range.end)
}

fn check_message(file: &str, message: &DescriptorProto, path: &str, failures: &mut Vec<String>) {
    let qualified = format!("{path}.{}", message.name);
    let fields = message
        .field
        .iter()
        .map(|field| field.number)
        .collect::<Vec<_>>();
    if let Some(max) = fields.iter().copied().max() {
        for number in 1..=max {
            if !fields.contains(&number) && !is_reserved(&message.reserved_range, number) {
                failures.push(format!(
                    "{file} message {qualified} has unreserved field-number gap {number}"
                ));
            }
        }
    }
    for nested in &message.nested_type {
        check_message(file, nested, &qualified, failures);
    }
}

#[test]
fn messages_reserve_every_field_number_gap() {
    let descriptor = descriptor();
    assert_eq!(
        descriptor.file.len(),
        13,
        "expected the thirteen Meta v1 proto files"
    );
    let mut failures = Vec::new();
    for file in &descriptor.file {
        for message in &file.message_type {
            check_message(&file.name, message, &file.name, &mut failures);
        }
    }
    assert!(
        failures.is_empty(),
        "Meta v1 protobuf descriptor gaps must be reserved:\n{}",
        failures.join("\n")
    );
}

#[test]
fn top_level_enum_zero_values_are_unspecified() {
    let descriptor = descriptor();
    let mut failures = Vec::new();
    for file in &descriptor.file {
        for value in &file.enum_type {
            let zeros = value
                .value
                .iter()
                .filter(|entry| entry.number == 0)
                .collect::<Vec<_>>();
            if zeros.len() != 1 {
                failures.push(format!(
                    "{} enum {} has {} zero values",
                    file.name,
                    value.name,
                    zeros.len()
                ));
            } else if !zeros[0].name.ends_with("_UNSPECIFIED") {
                failures.push(format!(
                    "{} enum {} zero value {} must end with _UNSPECIFIED",
                    file.name, value.name, zeros[0].name
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "Meta v1 top-level enum zero values must be *_UNSPECIFIED:\n{}",
        failures.join("\n")
    );
}
