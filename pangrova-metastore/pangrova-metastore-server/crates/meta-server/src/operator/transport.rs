use crate::config::input::{TLS_FILE_MAX, hex, invalid, read_local};
use meta_service::transport::tls::PinnedPeerVerifier;
use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};
use std::{io, path::Path, sync::Arc, time::Duration};
use tonic::transport::{ClientTlsConfig, Endpoint, Identity};
fn ioerr(_: impl std::fmt::Display) -> io::Error {
    invalid("invalid operator endpoint or TLS configuration")
}
pub(super) fn parse_timeout(text: &str) -> io::Result<Duration> {
    if text.len() > 20 || !text.bytes().all(|v| v.is_ascii_digit()) {
        return Err(invalid("operator RPC timeout must be decimal milliseconds"));
    }
    let millis = text
        .parse::<u64>()
        .map_err(|_| invalid("invalid operator RPC timeout"))?;
    if !(1..=5000).contains(&millis) {
        return Err(invalid("operator RPC timeout must be 1..5000 ms"));
    }
    Ok(Duration::from_millis(millis))
}
/// All operator commands use a single explicitly pinned endpoint. The caller
/// starts one deadline before connecting. No fallback seeds or automatic retries.
pub(super) fn endpoint(args: &[String]) -> io::Result<Endpoint> {
    if args.len() != 6 {
        return Err(invalid("operator connection requires six arguments"));
    }
    let endpoint = Endpoint::from_shared(args[0].clone()).map_err(ioerr)?;
    if endpoint.uri().scheme_str() != Some("https")
        || endpoint
            .uri()
            .authority()
            .is_none_or(|a| a.as_str().contains('@') || a.host().is_empty())
        || endpoint
            .uri()
            .path_and_query()
            .is_some_and(|v| v.as_str() != "/")
        || args[1].is_empty()
    {
        return Err(invalid(
            "explicit private HTTPS endpoint and TLS server name required",
        ));
    }
    let expected_leaf: [u8; 32] = hex(&args[2])?
        .try_into()
        .map_err(|_| invalid("exact server leaf pin required"))?;
    if expected_leaf == [0; 32] {
        return Err(invalid("nonzero exact server leaf pin required"));
    }
    let ca = read_local(Path::new(&args[3]), TLS_FILE_MAX, false)?;
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(&ca) {
        roots.add(cert.map_err(ioerr)?).map_err(ioerr)?;
    }
    let pin = PinnedPeerVerifier::new(
        Arc::new(roots),
        expected_leaf,
        Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
    )?;
    let tls = ClientTlsConfig::new()
        .domain_name(&args[1])
        .identity(Identity::from_pem(
            read_local(Path::new(&args[4]), TLS_FILE_MAX, false)?,
            read_local(Path::new(&args[5]), TLS_FILE_MAX, true)?,
        ));

    endpoint.tls_config_with_verifier(tls, pin).map_err(ioerr)
}
