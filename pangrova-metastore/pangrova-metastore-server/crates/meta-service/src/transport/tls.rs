//! Additional exact current peer leaf binding, never a replacement for
//! standard rustls certificate chain, hostname, expiry or signature checks.
mod client;
pub use client::ClientIdentity;

use rustls::{
    client::{
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
        WebPkiServerVerifier,
    },
    pki_types::{CertificateDer, ServerName, UnixTime},
    CertificateError, DigitallySignedStruct, DistinguishedName, Error, RootCertStore,
    SignatureScheme,
};
use sha2::{Digest, Sha256};
use std::{
    io,
    sync::{Arc, Mutex},
};
use tonic::{Request, Status};

/// Extract identity exclusively from the verified TLS connection.
pub(crate) fn certificate<T>(req: &Request<T>) -> Result<[u8; 32], Status> {
    let certs = req
        .peer_certs()
        .ok_or_else(|| Status::unauthenticated("mutual TLS required"))?;
    if certs.is_empty() || certs.len() > 8 {
        return Err(Status::unauthenticated(
            "invalid mutual TLS certificate chain",
        ));
    }
    let leaf = certs[0].as_ref();
    if leaf.is_empty() || leaf.len() > 65536 {
        return Err(Status::unauthenticated(
            "invalid mutual TLS leaf certificate",
        ));
    }
    Ok(Sha256::digest(leaf).into())
}

/// Opaque handshake identity. Holding a weak reference prevents address
/// reuse while a caller still compares against the previous presentation.
pub(crate) struct PeerGeneration(std::sync::Weak<PresentedChain>);

impl PeerGeneration {
    pub(crate) fn same_as(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }
}

#[derive(Debug)]
struct PresentedChain {
    leaf: CertificateDer<'static>,
    intermediates: Vec<CertificateDer<'static>>,
    name: ServerName<'static>,
    ocsp: Vec<u8>,
}

#[derive(Debug, Default)]
struct PeerIdentity {
    chain: Option<Arc<PresentedChain>>,
    rejected: bool,
}

#[derive(Debug)]
pub struct PinnedPeerVerifier {
    standard: Arc<WebPkiServerVerifier>,
    expected_leaf: [u8; 32],
    presented: Option<Mutex<PeerIdentity>>,
}
impl PinnedPeerVerifier {
    pub fn new(
        roots: Arc<RootCertStore>,
        expected_leaf: [u8; 32],
        provider: Arc<rustls::crypto::CryptoProvider>,
    ) -> io::Result<Arc<Self>> {
        Self::build(roots, expected_leaf, provider, None)
    }

    // Only reusable channels retain the peer's public chain.
    pub(crate) fn reusable(
        roots: Arc<RootCertStore>,
        expected_leaf: [u8; 32],
        provider: Arc<rustls::crypto::CryptoProvider>,
    ) -> io::Result<Arc<Self>> {
        Self::build(roots, expected_leaf, provider, Some(Mutex::default()))
    }

    fn build(
        roots: Arc<RootCertStore>,
        expected_leaf: [u8; 32],
        provider: Arc<rustls::crypto::CryptoProvider>,
        presented: Option<Mutex<PeerIdentity>>,
    ) -> io::Result<Arc<Self>> {
        if roots.is_empty() {
            return Err(io::Error::other("trusted peer CA roots required"));
        }
        let standard = WebPkiServerVerifier::builder_with_provider(roots, provider)
            .build()
            .map_err(|_| io::Error::other("standard peer TLS verifier configuration rejected"))?;
        Ok(Arc::new(Self {
            standard,
            expected_leaf,
            presented,
        }))
    }

    // Tonic can surface handshake failures as generic transport outages.
    // A rejected certificate or signature must stop discovery, including
    // on a reconnect. The rejection is terminal for this channel only.
    fn reject(&self) {
        if let Some(state) = &self.presented {
            if let Ok(mut identity) = state.lock() {
                identity.rejected = true;
                identity.chain = None;
            }
        }
    }

    pub(crate) fn rejected(&self) -> bool {
        self.presented.as_ref().is_some_and(|state| {
            state
                .lock()
                .map(|identity| identity.rejected)
                .unwrap_or(true)
        })
    }

    /// Every successful handshake installs a fresh Arc, even for the same
    /// leaf pin. A rejected chain or signature never yields a generation.
    pub(crate) fn generation(&self) -> Option<PeerGeneration> {
        let identity = self.presented.as_ref()?.lock().ok()?;
        if identity.rejected {
            return None;
        }
        Some(PeerGeneration(Arc::downgrade(identity.chain.as_ref()?)))
    }

    pub(crate) fn current_at(&self, now: UnixTime) -> bool {
        let Some(chain) = &self.presented else {
            return false;
        };
        let Ok(guard) = chain.lock() else {
            return false;
        };
        let Some(peer) = guard.chain.clone() else {
            return false;
        };
        drop(guard);
        self.standard
            .verify_server_cert(&peer.leaf, &peer.intermediates, &peer.name, &peer.ocsp, now)
            .is_ok()
    }

    fn verify_and_pin(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        let verified = self.standard.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        )?;
        let observed: [u8; 32] = Sha256::digest(end_entity.as_ref()).into();
        if observed != self.expected_leaf {
            return Err(Error::InvalidCertificate(
                CertificateError::ApplicationVerificationFailure,
            ));
        }
        if let Some(presented) = &self.presented {
            if ocsp_response.len() > 65536
                || intermediates.len() >= 8
                || end_entity.len() > 65536
                || intermediates.iter().any(|c| c.len() > 65536)
            {
                return Err(Error::InvalidCertificate(
                    CertificateError::ApplicationVerificationFailure,
                ));
            }
            let mut identity = presented
                .lock()
                .map_err(|_| Error::General("peer identity unavailable".into()))?;
            if identity.rejected {
                return Err(Error::InvalidCertificate(
                    CertificateError::ApplicationVerificationFailure,
                ));
            }
            identity.chain = Some(Arc::new(PresentedChain {
                leaf: end_entity.clone().into_owned(),
                intermediates: intermediates
                    .iter()
                    .map(|c| c.clone().into_owned())
                    .collect(),
                name: server_name.to_owned(),
                ocsp: ocsp_response.to_vec(),
            }));
        }
        Ok(verified)
    }
}
impl ServerCertVerifier for PinnedPeerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        self.verify_and_pin(end_entity, intermediates, server_name, ocsp_response, now)
            .inspect_err(|_| self.reject())
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.standard
            .verify_tls12_signature(message, cert, dss)
            .inspect_err(|_| self.reject())
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.standard
            .verify_tls13_signature(message, cert, dss)
            .inspect_err(|_| self.reject())
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.standard.supported_verify_schemes()
    }
    fn requires_raw_public_keys(&self) -> bool {
        self.standard.requires_raw_public_keys()
    }
    fn root_hint_subjects(&self) -> Option<&[DistinguishedName]> {
        self.standard.root_hint_subjects()
    }
}
