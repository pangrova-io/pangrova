//! One HTTP/2 transport per Raft connection and exact resolved endpoint.
//! Only the channel owns the presented server chain. A rejected generation
//! cannot be revived by another handshake or a later successful route lookup.
use super::{unavailable, wire, ClientIdentity, CryptoProvider, PeerEndpoint, RootCertStore};
use crate::transport::tls::{PeerGeneration, PinnedPeerVerifier};
use rustls::pki_types::UnixTime;
use std::{
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use tonic::{
    service::{interceptor::InterceptedService, Interceptor},
    transport::{Channel, ClientTlsConfig, Endpoint},
    Request, Status,
};

pub(super) type Client =
    wire::meta_peer_service_client::MetaPeerServiceClient<InterceptedService<Channel, Session>>;

#[derive(Clone)]
pub(super) struct Transport {
    pub(super) client: Client,
    pub(super) session: Session,
}

#[derive(Clone)]
pub(super) struct Session(Arc<Authenticated>);
struct Authenticated {
    local: ClientIdentity,
    remote: Arc<PinnedPeerVerifier>,
    verification: Mutex<Verification>,
    #[cfg(test)]
    checks: std::sync::atomic::AtomicUsize,
}

enum Verification {
    Unchecked,
    Current(UnixTime, PeerGeneration),
    Retired,
}

impl Session {
    pub(super) fn current(&self) -> bool {
        self.verify(UnixTime::now)
    }

    #[cfg(test)]
    fn current_at(&self, now: UnixTime) -> bool {
        self.verify(|| now)
    }

    fn verify(&self, clock: impl FnOnce() -> UnixTime) -> bool {
        let state = &self.0;
        let Ok(mut checked) = state.verification.lock() else {
            return false;
        };
        if matches!(*checked, Verification::Retired) {
            return false;
        }
        // Sample after waiting. WebPKI receives a whole-second UnixTime.
        // Reuse requires that exact value, the same immutable local chain
        // and trust roots, and the same presentation on this transport.
        let now = clock();
        let Some(generation) = state.remote.generation() else {
            *checked = Verification::Retired;
            return false;
        };
        if let Verification::Current(at, chain) = &*checked {
            if now == *at && generation.same_as(chain) {
                return true;
            }
        }
        #[cfg(test)]
        state
            .checks
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if !state.local.current_at(now)
            || !state.remote.current_at(now)
            || !state
                .remote
                .generation()
                .is_some_and(|live| generation.same_as(&live))
        {
            *checked = Verification::Retired;
            return false;
        }
        *checked = Verification::Current(now, generation);
        true
    }
}

impl Interceptor for Session {
    fn call(&mut self, request: Request<()>) -> Result<Request<()>, Status> {
        // Frame encoding, snapshot preparation or transport backpressure can
        // consume the remaining certificate lifetime after route selection.
        if !self.current() {
            return Err(Status::unauthenticated("peer TLS identity unavailable"));
        }
        Ok(request)
    }
}

impl Transport {
    pub(super) async fn connect(
        endpoint: &PeerEndpoint,
        roots: Arc<RootCertStore>,
        crypto: Arc<CryptoProvider>,
        identity: ClientIdentity,
        timeout: Duration,
        size: usize,
    ) -> io::Result<Self> {
        let ep = Endpoint::from_shared(endpoint.https_uri.clone()).map_err(|_| unavailable())?;
        if ep.uri().scheme_str() != Some("https")
            || ep.uri().host() != Some(endpoint.dns_name.as_str())
            || ep.uri().path() != "/"
            || ep.uri().query().is_some()
            || !identity.current_at(UnixTime::now())
        {
            return Err(unavailable());
        }
        let pin = PinnedPeerVerifier::reusable(roots, endpoint.server_leaf_sha256, crypto)?;
        let tls = ClientTlsConfig::new()
            .domain_name(endpoint.dns_name.clone())
            .identity(identity.credentials());
        let channel = ep
            .connect_timeout(timeout)
            .tls_config_with_verifier(tls, pin.clone())
            .map_err(|_| unavailable())?
            .connect()
            .await
            .map_err(|_| unavailable())?;
        let session = Session(Arc::new(Authenticated {
            local: identity,
            remote: pin,
            verification: Mutex::new(Verification::Unchecked),
            #[cfg(test)]
            checks: std::sync::atomic::AtomicUsize::new(0),
        }));
        let client = Client::new(InterceptedService::new(channel, session.clone()))
            .max_encoding_message_size(size)
            .max_decoding_message_size(size);
        Ok(Self { client, session })
    }
}

#[cfg(test)]
mod tests;
