use crate::config::input::{hex, invalid, read_local, TLS_FILE_MAX};
use meta_service::transport::PinnedPeerVerifier;
use rustls::{
    pki_types::{pem::PemObject, CertificateDer},
    RootCertStore,
};
use std::{io, path::Path, sync::Arc};
use tonic::transport::{ClientTlsConfig, Endpoint, Identity};
fn ioerr(_: impl std::fmt::Display) -> io::Error {
    invalid("invalid operator endpoint or TLS configuration")
}
/// All operator commands use a single explicitly pinned endpoint. The caller
/// starts one deadline before connecting. No fallback seeds or automatic retries.
pub(super) fn endpoint(args: &crate::cli::TransportArgs) -> io::Result<Endpoint> {
    let endpoint = Endpoint::from_shared(args.endpoint.clone()).map_err(ioerr)?;
    if endpoint.uri().scheme_str() != Some("https")
        || endpoint
            .uri()
            .authority()
            .is_none_or(|a| a.as_str().contains('@') || a.host().is_empty())
        || endpoint
            .uri()
            .path_and_query()
            .is_some_and(|v| v.as_str() != "/")
        || args.tls_server_name.is_empty()
    {
        return Err(invalid(
            "explicit private HTTPS endpoint and TLS server name required",
        ));
    }
    let expected_leaf: [u8; 32] = hex(&args.server_leaf_sha256)?
        .try_into()
        .map_err(|_| invalid("exact server leaf pin required"))?;
    if expected_leaf == [0; 32] {
        return Err(invalid("nonzero exact server leaf pin required"));
    }
    let ca = read_local(Path::new(&args.ca), TLS_FILE_MAX, false)?;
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
        .domain_name(&args.tls_server_name)
        .identity(Identity::from_pem(
            read_local(Path::new(&args.certificate), TLS_FILE_MAX, false)?,
            read_local(Path::new(&args.key), TLS_FILE_MAX, true)?,
        ));

    endpoint.tls_config_with_verifier(tls, pin).map_err(ioerr)
}
