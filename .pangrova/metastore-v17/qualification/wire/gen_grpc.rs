fn main() -> Result<(),Box<dyn std::error::Error>> {let a:Vec<String>=std::env::args().collect();tonic_prost_build::configure().out_dir(&a[3]).compile_protos(&[&a[1]],&[&a[2]])?;Ok(())}
