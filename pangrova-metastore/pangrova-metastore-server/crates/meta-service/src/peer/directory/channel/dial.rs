//! Share only a concurrent connection attempt to one immutable seed.
//! Each caller keeps its own deadline, certificate checks and directory RPC.
use super::{
    denied, unavailable, Client, PinnedPeerVerifier, RemoteDirectoryClient, Seed, Transport,
};
use crate::peer::directory::endpoint;
use meta_raft::state_machine::read::deadline::ReadDeadline;
use std::{
    io,
    sync::{Arc, Mutex, Weak},
};
use tokio::{sync::OnceCell, time::timeout_at};
use tonic::transport::ClientTlsConfig;

#[derive(Default)]
pub(super) struct Dial {
    pending: Mutex<Weak<OnceCell<Outcome>>>,
}

enum Outcome {
    Connected(Arc<Transport>),
    Rejected,
    Unavailable,
}

impl Dial {
    fn join(&self) -> io::Result<Arc<OnceCell<Outcome>>> {
        let mut pending = self.pending.lock().map_err(|_| unavailable())?;
        if let Some(attempt) = pending.upgrade().filter(|cell| !cell.initialized()) {
            return Ok(attempt);
        }
        // Never remember a failure, even if an earlier waiter has not
        // consumed it yet. A later discovery must try this seed in order.
        let attempt = Arc::new(OnceCell::new());
        *pending = Arc::downgrade(&attempt);
        Ok(attempt)
    }
}

impl RemoteDirectoryClient {
    pub(super) async fn dial(
        &self,
        seed: &Seed,
        deadline: ReadDeadline,
    ) -> io::Result<Arc<Transport>> {
        let attempt = seed.dial.join()?;
        // Cancelling a waiter drops only its wait. If the dialler is
        // cancelled, OnceCell lets a remaining waiter use its own budget.
        let result = timeout_at(
            deadline.monotonic_end(),
            attempt.get_or_try_init(|| self.connect(seed, deadline)),
        )
        .await
        .map_err(|_| unavailable())??;
        match result {
            Outcome::Connected(transport) => {
                deadline
                    .check(self.clock.now()?, None)
                    .map_err(|_| unavailable())?;
                Ok(transport.clone())
            }
            Outcome::Rejected => Err(denied()),
            Outcome::Unavailable => Err(unavailable()),
        }
    }

    async fn connect(&self, seed: &Seed, deadline: ReadDeadline) -> io::Result<Outcome> {
        // Another caller can finish between the initial cache miss and
        // joining this attempt. Recheck before opening another socket.
        deadline
            .check(self.clock.now()?, None)
            .map_err(|_| unavailable())?;
        if let Some(live) = seed.live_channel()? {
            return Ok(Outcome::Connected(live));
        }
        let pin = &seed.pin;
        let verifier = PinnedPeerVerifier::reusable(
            self.roots.clone(),
            pin.certificate_sha256,
            self.crypto.clone(),
        )?;
        let cap = self.connect_timeout.min(deadline.remaining_monotonic());
        if cap.is_zero() {
            return Err(unavailable());
        }
        let tls = ClientTlsConfig::new()
            .domain_name(pin.dns_name.clone())
            .identity(self.identity.credentials())
            .timeout(cap);
        let channel = endpoint(pin)?
            .connect_timeout(cap)
            .tls_config_with_verifier(tls, verifier.clone())
            .map_err(|_| denied())?
            .connect()
            .await;
        // Only an actual handshake result is shared. In particular the
        // dialler's own expiry cannot exhaust another caller's deadline.
        if verifier.rejected() {
            return Ok(Outcome::Rejected);
        }
        deadline
            .check(self.clock.now()?, None)
            .map_err(|_| unavailable())?;
        let Ok(channel) = channel else {
            return Ok(Outcome::Unavailable);
        };
        let client = Client::new(channel)
            .max_encoding_message_size(4096)
            .max_decoding_message_size(self.max_response);
        let transport = Arc::new(Transport { client, verifier });
        seed.install(transport.clone(), self.idle_limit())?;
        Ok(Outcome::Connected(transport))
    }
}
