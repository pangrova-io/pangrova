fn main()->Result<(),Box<dyn std::error::Error>>{
 let args:Vec<String>=std::env::args().collect();
 tonic_prost_build::configure().codec_path("crate::canonical_codec::CanonicalCodec").out_dir(&args[3]).compile_protos(&[&args[1]],&[&args[2]])?;Ok(())
}
