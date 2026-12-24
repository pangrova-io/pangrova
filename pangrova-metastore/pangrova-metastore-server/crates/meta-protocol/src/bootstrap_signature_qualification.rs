//! Actual final sole AWS-LC provider signed bootstrap qualification,
//! using ephemeral OpenSSL-generated test key and exact canonical signed body.
use crate::bootstrap_model::{RootBootstrapManifest,VerifiedRootBootstrap,tests::{fixture,instant}};
use crate::storage_model::MembershipLimits;
use sha2::{Digest,Sha256};
use std::{fs,io,process::Command,path::PathBuf};
struct Root(PathBuf);impl Drop for Root{fn drop(&mut self){let _=fs::remove_dir_all(&self.0);}}
fn openssl(args:&[&std::ffi::OsStr])->io::Result<()>{
    if Command::new("openssl").args(args).output()?.status.success(){Ok(())}else{Err(io::Error::other("test-only openssl failed"))}
}
#[test]fn actual_signed_root_bootstrap_nonzero_initializer_and_rejections(){
    let original=fixture();let body=original.canonical_bytes().unwrap();assert_eq!(RootBootstrapManifest::decode(&body).unwrap(),original);
    let limits=MembershipLimits{max_configs:4,max_voters_per_config:16,max_nodes:32,max_endpoint_bytes:256,max_payload_bytes:4096};
    assert_eq!(original.expected_membership(limits).unwrap().log_id.unwrap().node_id,7);
    let mut wrong_genesis=original.clone();wrong_genesis.descriptor.membership_log_id.node_id=0;
    assert!(wrong_genesis.canonical_bytes().is_err());
    let mut missing_commit=original.clone();missing_commit.root_genesis_sha256=[0;32];assert!(missing_commit.canonical_bytes().is_err());
    let root=std::env::temp_dir().join(format!("pangrova-root-bootstrap-signature-{}",std::process::id()));
    let mut dir=fs::DirBuilder::new();#[cfg(unix)]{use std::os::unix::fs::DirBuilderExt;dir.mode(0o700);}dir.create(&root).unwrap();
    let root=Root(fs::canonicalize(root).unwrap());let key=root.0.join("key.pem");let public=root.0.join("public.der");
    let message=root.0.join("canonical.bin");let signature=root.0.join("signature.bin");fs::write(&message,&body).unwrap();
    let os=std::ffi::OsStr::new;
    openssl(&[os("genpkey"),os("-algorithm"),os("ED25519"),os("-out"),key.as_os_str()]).unwrap();
    openssl(&[os("pkey"),os("-in"),key.as_os_str(),os("-pubout"),os("-outform"),os("DER"),os("-out"),public.as_os_str()]).unwrap();
    let spki=fs::read(public).unwrap();
    let prefix=[0x30,0x2a,0x30,0x05,0x06,0x03,0x2b,0x65,0x70,0x03,0x21,0x00];
    let raw:[u8;32]=spki.strip_prefix(&prefix).unwrap().try_into().unwrap();let pin=Sha256::digest(raw).into();
    openssl(&[os("pkeyutl"),os("-sign"),os("-rawin"),os("-inkey"),key.as_os_str(),os("-in"),message.as_os_str(),os("-out"),signature.as_os_str()]).unwrap();
    let sig=fs::read(signature).unwrap();assert_eq!(sig.len(),64);
    let mut signed=body.clone();signed.extend(&sig);
    let provider=rustls::crypto::aws_lc_rs::default_provider();
    let verified=VerifiedRootBootstrap::verify(&signed,&raw,pin,&provider,instant(120)).unwrap();
    assert_eq!(verified.manifest(),&original);
    assert!(verified.require_local(&original.descriptor.replica_nodes[0].placement,[7;32]).is_ok());
    assert!(verified.require_local(&original.descriptor.replica_nodes[0].placement,[8;32]).is_err());
    let enrolled=&original.descriptor.replica_nodes[0];
    assert!(verified.require_process(&enrolled.placement,[7;32],&enrolled.process_incarnation).is_ok());
    assert!(verified.require_process(&enrolled.placement,[7;32],b"wrong process").is_err());
    assert!(verified.require_process(&enrolled.placement,[7;32],b"").is_err());
    for time in [99,200]{assert!(VerifiedRootBootstrap::verify(&signed,&raw,pin,&provider,instant(time)).is_err());}
    let mut bad_pin=pin;bad_pin[0]^=1;assert!(VerifiedRootBootstrap::verify(&signed,&raw,bad_pin,&provider,instant(120)).is_err());
    let mut bad=signed.clone();*bad.last_mut().unwrap()^=1;
    assert!(VerifiedRootBootstrap::verify(&bad,&raw,pin,&provider,instant(120)).is_err());
    let mut changed=original.clone();changed.descriptor.replica_nodes[0].process_incarnation.push(1);
    let mut different_valid=changed.canonical_bytes().unwrap();different_valid.extend(&sig);
    assert!(VerifiedRootBootstrap::verify(&different_valid,&raw,pin,&provider,instant(120)).is_err());
    let mut changed=original.clone();changed.unreleased_max_log_bytes-=1;
    let mut different_valid=changed.canonical_bytes().unwrap();different_valid.extend(&sig);
    assert!(VerifiedRootBootstrap::verify(&different_valid,&raw,pin,&provider,instant(120)).is_err());
    let mut changed=original.clone();changed.root_genesis_sha256[0]^=1;
    let mut different_valid=changed.canonical_bytes().unwrap();different_valid.extend(&sig);
    assert!(VerifiedRootBootstrap::verify(&different_valid,&raw,pin,&provider,instant(120)).is_err());
    assert!(VerifiedRootBootstrap::verify(&signed[..signed.len()-1],&raw,pin,&provider,instant(120)).is_err());
}
