fn main() -> Result<(),Box<dyn std::error::Error>> {
 let args:Vec<String>=std::env::args().collect();
 prost_build::Config::new().out_dir(&args[3]).compile_protos(&[&args[4],&args[5]], &[&args[1],&args[2]])?;
 Ok(())
}
