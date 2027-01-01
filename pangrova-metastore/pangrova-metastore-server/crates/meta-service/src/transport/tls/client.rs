//! The local identity and its original trust roots belong to one client.
//! A retained HTTP/2 session cannot outlive its mutually authenticated chain.
use rustls::{
    crypto::CryptoProvider,
    pki_types::{CertificateDer, UnixTime},
    server::{danger::ClientCertVerifier, WebPkiClientVerifier},
    RootCertStore,
};
use sha2::{Digest, Sha256};
use std::{io, sync::Arc};
use tonic::transport::Identity;

#[derive(Clone)]
pub struct ClientIdentity {
    identity: Identity,
    chain: Arc<[CertificateDer<'static>]>,
    verifier: Arc<dyn ClientCertVerifier>,
}

impl ClientIdentity {
    /// Supply the chain parsed from the same immutable PEM as the identity.
    pub fn new(
        identity: Identity,
        chain: Arc<[CertificateDer<'static>]>,
        roots: Arc<RootCertStore>,
        crypto: Arc<CryptoProvider>,
    ) -> io::Result<Self> {
        if chain.is_empty()
            || chain.len() > 8
            || chain
                .iter()
                .any(|cert| cert.is_empty() || cert.len() > 65536)
        {
            return Err(io::Error::other("invalid local TLS chain"));
        }
        let verifier = WebPkiClientVerifier::builder_with_provider(roots, crypto)
            .build()
            .map_err(|_| io::Error::other("invalid local TLS trust roots"))?;
        Ok(Self {
            identity,
            chain,
            verifier,
        })
    }

    pub(crate) fn leaf(&self) -> [u8; 32] {
        Sha256::digest(self.chain[0].as_ref()).into()
    }

    pub(crate) fn credentials(&self) -> Identity {
        self.identity.clone()
    }

    pub(crate) fn current_at(&self, now: UnixTime) -> bool {
        self.verifier
            .verify_client_cert(&self.chain[0], &self.chain[1..], now)
            .is_ok()
    }
}
