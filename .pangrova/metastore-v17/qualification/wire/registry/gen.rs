use std::path::PathBuf;
fn main(){let a:Vec<_>=std::env::args_os().collect();let mut c=prost_build::Config::new();c.out_dir(PathBuf::from(&a[2]));c.include_file("meta_v1.rs");c.btree_map(["."]);c.file_descriptor_set_path(PathBuf::from(&a[1])).skip_protoc_run().compile_protos(&[] as &[PathBuf],&[] as &[PathBuf]).unwrap();}
