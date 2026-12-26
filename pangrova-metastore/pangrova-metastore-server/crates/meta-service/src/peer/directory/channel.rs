//! One reusable HTTP/2 channel per immutable local seed. Each use still
//! performs its own mTLS identity checks and root RPC with a fresh deadline.
use super::{denied, endpoint, unavailable, Client, RemoteDirectoryClient, RootDirectorySeed};
use crate::transport::tls::PinnedPeerVerifier;
use meta_raft::state_machine::read_deadline::ReadDeadline;
use rustls::pki_types::UnixTime;
use std::{
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{oneshot, Mutex as AsyncMutex},
    time::{timeout_at, Instant},
};
use tonic::transport::ClientTlsConfig;

pub(super) struct Seed {
    pub(super) pin: RootDirectorySeed,
    dial: AsyncMutex<()>,
    current: Arc<Mutex<Option<Cached>>>,
}

struct Transport {
    client: Client,
    verifier: Arc<PinnedPeerVerifier>,
}

struct Cached {
    transport: Arc<Transport>,
    idle_until: Instant,
    // Dropping this generation also wakes its idle task on eviction or host shutdown.
    _retire: oneshot::Sender<()>,
}

/// A cancelled or unverified RPC must not leave its channel available for
/// another lookup. A late error can retire only the generation that saw it.
pub(super) struct RequestChannel<'a> {
    seed: &'a Seed,
    transport: Arc<Transport>,
    confirmed: bool,
}

impl Drop for RequestChannel<'_> {
    fn drop(&mut self) {
        if self.confirmed {
            return;
        }
        if let Ok(mut cached) = self.seed.current.lock() {
            if cached
                .as_ref()
                .is_some_and(|entry| Arc::ptr_eq(&entry.transport, &self.transport))
            {
                cached.take();
            }
        }
    }
}

impl RequestChannel<'_> {
    pub(super) fn client(&self) -> Client {
        self.transport.client.clone()
    }

    pub(super) fn rejected(&self) -> bool {
        self.transport.verifier.rejected()
    }

    pub(super) fn check_identity(
        &self,
        owner: &RemoteDirectoryClient,
        now: UnixTime,
    ) -> io::Result<()> {
        if !self
            .seed
            .current
            .lock()
            .map_err(|_| unavailable())?
            .as_ref()
            .is_some_and(|entry| Arc::ptr_eq(&entry.transport, &self.transport))
        {
            return Err(unavailable());
        }
        if !self.transport.verifier.current_at(now)
            || owner
                .local_verifier
                .verify_client_cert(&owner.chain[0], &owner.chain[1..], now)
                .is_err()
        {
            return Err(denied());
        }
        Ok(())
    }

    pub(super) fn confirm(mut self, idle: Duration) -> io::Result<()> {
        let mut current = self.seed.current.lock().map_err(|_| unavailable())?;
        let entry = current
            .as_mut()
            .filter(|entry| Arc::ptr_eq(&entry.transport, &self.transport))
            .ok_or_else(unavailable)?;
        if self.rejected() {
            return Err(denied());
        }
        entry.idle_until = Instant::now() + idle;
        self.confirmed = true;
        Ok(())
    }
}

impl Seed {
    pub(super) fn new(pin: RootDirectorySeed) -> Self {
        Self {
            pin,
            dial: AsyncMutex::new(()),
            current: Arc::default(),
        }
    }

    #[cfg(test)]
    pub(super) fn cached(&self) -> bool {
        self.current.lock().unwrap().is_some()
    }

    fn live_channel(&self) -> io::Result<Option<Arc<Transport>>> {
        let mut cached = self.current.lock().map_err(|_| unavailable())?;
        if cached.as_ref().is_some_and(|entry| {
            Instant::now() >= entry.idle_until && Arc::strong_count(&entry.transport) == 1
        }) {
            cached.take();
        }
        Ok(cached.as_ref().map(|entry| entry.transport.clone()))
    }

    fn install(&self, transport: Arc<Transport>, idle: Duration) -> io::Result<()> {
        let (retire, mut retired) = oneshot::channel();
        let mut end = Instant::now() + idle;
        let slot = Arc::downgrade(&self.current);
        let generation = Arc::downgrade(&transport);
        *self.current.lock().map_err(|_| unavailable())? = Some(Cached {
            transport,
            idle_until: end,
            _retire: retire,
        });
        // Only weak references survive a sleep. Even with no subsequent
        // request the idle socket, TLS configuration and session cache go away.
        tokio::spawn(async move {
            while timeout_at(end, &mut retired).await.is_err() {
                let Some(slot) = slot.upgrade() else { break };
                let Ok(mut current) = slot.lock() else { break };
                let Some(entry) = current.as_ref() else { break };
                if generation.as_ptr() != Arc::as_ptr(&entry.transport) {
                    break;
                }
                let now = Instant::now();
                if entry.idle_until > now {
                    end = entry.idle_until;
                } else if Arc::strong_count(&entry.transport) > 1 {
                    end = now + idle;
                } else {
                    current.take();
                    break;
                }
            }
        });
        Ok(())
    }
}

impl RemoteDirectoryClient {
    pub(super) fn idle_limit(&self) -> Duration {
        self.seed_timeout.min(Duration::from_secs(5))
    }

    pub(super) async fn checkout<'a>(
        &self,
        seed: &'a Seed,
        deadline: ReadDeadline,
    ) -> io::Result<RequestChannel<'a>> {
        // Serialize only construction. Independent reads multiplex over the
        // selected channel after the dial gate is released.
        let _dial = seed.dial.lock().await;
        deadline
            .check(self.clock.now()?, None)
            .map_err(|_| unavailable())?;
        let transport = if let Some(live) = seed.live_channel()? {
            live
        } else {
            let pin = &seed.pin;
            let verifier = PinnedPeerVerifier::directory(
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
                .identity(self.identity.clone())
                .timeout(cap);
            let channel = endpoint(pin)?
                .connect_timeout(cap)
                .tls_config_with_verifier(tls, verifier.clone())
                .map_err(|_| denied())?
                .connect()
                .await
                .map_err(|_| {
                    if verifier.rejected() {
                        denied()
                    } else {
                        unavailable()
                    }
                })?;
            let client = Client::new(channel)
                .max_encoding_message_size(4096)
                .max_decoding_message_size(self.max_response);
            let transport = Arc::new(Transport { client, verifier });
            seed.install(transport.clone(), self.idle_limit())?;
            transport
        };
        Ok(RequestChannel {
            seed,
            transport,
            confirmed: false,
        })
    }
}
