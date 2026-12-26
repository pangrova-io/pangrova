//! The admin and voter clients each own one idle provider connection.
//! A checkout is exclusive. Failure, cancellation or uncertain submission
//! drops that socket and its TLS state without affecting a later generation.
use super::{check, invalid, Client, ProviderIdentity, TrustedReadClock, WIRE};
use crate::task::{TaskCancellation, TaskGroup};
use crate::transport::{ClientIdentity, PinnedPeerVerifier};
use meta_raft::replica::ReadDeadline;
use rustls::{crypto::CryptoProvider, pki_types::UnixTime, RootCertStore};
use std::{
    io,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{sync::oneshot, time::Instant};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

#[cfg(test)]
mod tests;

pub(super) struct ProviderTransport {
    endpoint: Endpoint,
    dns: String,
    local: ClientIdentity,
    roots: Arc<RootCertStore>,
    crypto: Arc<CryptoProvider>,
    connect_timeout: Duration,
    state: Arc<Mutex<State>>,
    tasks: TaskGroup,
}

pub(super) struct Connection {
    generation: Arc<Generation>,
    verifier: Arc<PinnedPeerVerifier>,
    channel: Channel,
}

// An empty generation is also unique. A failed lookup followed by a
// re-enrollment must never let an old observer become current again.
#[derive(Default)]
pub(super) struct Generation {
    provider: Option<ProviderIdentity>,
    previous: Weak<Generation>,
}

#[derive(Default)]
struct State {
    // A generation is only a transport key. Every operation resolves the
    // exact live provider independently, including after a cache hit.
    generation: Arc<Generation>,
    idle: Option<(Connection, Instant)>,
    timer: Option<oneshot::Sender<()>>,
}

impl ProviderTransport {
    #[cfg(test)]
    pub(super) fn new(
        https: String,
        dns: String,
        local: ClientIdentity,
        roots: Arc<RootCertStore>,
        crypto: Arc<CryptoProvider>,
        connect_timeout: Duration,
    ) -> io::Result<Self> {
        Self::new_with_tasks(
            https,
            dns,
            local,
            roots,
            crypto,
            connect_timeout,
            TaskGroup::new(),
        )
    }
    pub(super) fn new_with_tasks(
        https: String,
        dns: String,
        local: ClientIdentity,
        roots: Arc<RootCertStore>,
        crypto: Arc<CryptoProvider>,
        connect_timeout: Duration,
        tasks: TaskGroup,
    ) -> io::Result<Self> {
        let endpoint = Endpoint::from_shared(https).map_err(|_| invalid())?;
        let uri = endpoint.uri();
        if uri.scheme_str() != Some("https")
            || uri.host() != Some(&dns)
            || uri.path() != "/"
            || uri.query().is_some()
            || uri.authority().is_none_or(|a| a.as_str().contains('@'))
            || roots.is_empty()
            || connect_timeout.is_zero()
        {
            return Err(invalid());
        }
        Ok(Self {
            endpoint,
            dns,
            local,
            roots,
            crypto,
            connect_timeout,
            state: Arc::default(),
            tasks,
        })
    }

    pub(super) fn generation(&self) -> io::Result<Arc<Generation>> {
        Ok(self.state.lock().map_err(|_| invalid())?.generation.clone())
    }

    pub(super) fn retire(&self, observed: &Arc<Generation>) {
        if let Ok(mut state) = self.state.lock() {
            if Arc::ptr_eq(&state.generation, observed) {
                state.idle.take();
                state.generation = Arc::default();
            }
        }
    }

    /// A late revalidation of A cannot retire B, even if both have the
    /// same certificate and the lookup fails before returning an identity.
    pub(super) fn confirm(
        &self,
        socket: &Connection,
        lookup: io::Result<ProviderIdentity>,
    ) -> io::Result<()> {
        let provider = lookup.inspect_err(|_| self.retire(&socket.generation))?;
        if socket.generation.provider.as_ref() != Some(&provider) {
            self.retire(&socket.generation);
            return Err(invalid());
        }
        self.state
            .lock()
            .map_err(|_| invalid())?
            .require_current(socket)
    }

    pub(super) async fn checkout(
        &self,
        observed: &Arc<Generation>,
        provider: &ProviderIdentity,
        deadline: ReadDeadline,
    ) -> io::Result<Connection> {
        let (generation, cached) = self
            .state
            .lock()
            .map_err(|_| invalid())?
            .select(observed, provider)?;
        if let Some(connection) = cached {
            return Ok(connection);
        }
        let cap = self.connect_timeout.min(deadline.remaining_monotonic());
        if cap.is_zero() || !self.local.current_at(UnixTime::now()) {
            return Err(invalid());
        }
        let verifier = PinnedPeerVerifier::reusable(
            self.roots.clone(),
            provider.certificate_sha256,
            self.crypto.clone(),
        )?;
        let tls = ClientTlsConfig::new()
            .domain_name(self.dns.clone())
            .identity(self.local.credentials())
            .timeout(cap);
        let channel = self
            .endpoint
            .clone()
            .connect_timeout(cap)
            .tls_config_with_verifier(tls, verifier.clone())
            .map_err(|_| invalid())?
            .connect()
            .await
            .map_err(|_| invalid())?;
        Ok(Connection {
            generation,
            verifier,
            channel,
        })
    }

    fn check_identity(&self, socket: &Connection, now: UnixTime) -> io::Result<()> {
        if !socket.verifier.current_at(now) || !self.local.current_at(now) {
            return Err(invalid());
        }
        Ok(())
    }

    /// No generated client is exposed until both the fresh role and the two
    /// certificate chains have been checked for this call.
    pub(super) fn client(&self, socket: &Connection) -> io::Result<Client> {
        self.check_identity(socket, UnixTime::now())?;
        self.state
            .lock()
            .map_err(|_| invalid())?
            .require_current(socket)?;
        Ok(Client::new(socket.channel.clone())
            .max_encoding_message_size(WIRE)
            .max_decoding_message_size(WIRE))
    }

    /// Only a complete, validated read can return a channel. Once-only
    /// mutations release their connection directly after handling the ACK.
    pub(super) fn return_read(
        &self,
        socket: Connection,
        deadline: ReadDeadline,
        clock: &dyn TrustedReadClock,
        cold_clock: Option<&dyn TrustedReadClock>,
    ) -> io::Result<()> {
        self.check_identity(&socket, UnixTime::now())?;
        check(clock, deadline)?;
        if let Some(cold) = cold_clock {
            check(cold, deadline)?;
        }
        let mut state = self.state.lock().map_err(|_| invalid())?;
        state.require_current(&socket)?;
        if deadline.remaining_monotonic().is_zero() {
            return Err(invalid());
        }
        if state.idle.is_some() {
            return Ok(());
        }
        let until = Instant::now() + self.connect_timeout.min(Duration::from_secs(5));
        state.idle = Some((socket, until));
        if state.timer.is_none() {
            let (shutdown, stopped) = oneshot::channel();
            state.timer = Some(shutdown);
            let weak = Arc::downgrade(&self.state);
            self.tasks.spawn("provider_idle", move |cancellation| {
                expire(weak, stopped, until, cancellation)
            })?;
        }
        Ok(())
    }
}

impl State {
    fn select(
        &mut self,
        observed: &Arc<Generation>,
        provider: &ProviderIdentity,
    ) -> io::Result<(Arc<Generation>, Option<Connection>)> {
        let same = self.generation.provider.as_ref() == Some(provider);
        // Simultaneous lookups from the same generation can agree on its
        // immediate successor. A conflicting or superseded lookup must not
        // replace it or consume its idle connection.
        let simultaneous = same && self.generation.previous.as_ptr() == Arc::as_ptr(observed);
        if !simultaneous && !Arc::ptr_eq(&self.generation, observed) {
            return Err(invalid());
        }
        if !same {
            self.idle.take();
            self.generation = Arc::new(Generation {
                provider: Some(provider.clone()),
                previous: Arc::downgrade(observed),
            });
        }
        let cached = self
            .idle
            .take()
            .filter(|(_, until)| Instant::now() < *until);
        Ok((self.generation.clone(), cached.map(|(socket, _)| socket)))
    }

    fn require_current(&self, socket: &Connection) -> io::Result<()> {
        if !Arc::ptr_eq(&self.generation, &socket.generation) || socket.verifier.rejected() {
            return Err(invalid());
        }
        Ok(())
    }
}

/// At most one timer per client. It never owns a channel or the host during
/// sleep and is cancelled by the host task group on shutdown.
async fn expire(
    state: Weak<Mutex<State>>,
    mut stopped: oneshot::Receiver<()>,
    mut until: Instant,
    mut cancellation: TaskCancellation,
) {
    loop {
        let sleep = tokio::time::sleep_until(until);
        tokio::pin!(sleep);
        tokio::select! {
            biased;
            _ = cancellation.stopped() => break,
            _ = &mut stopped => break,
            _ = &mut sleep => {
                let Some(owner) = state.upgrade() else { break };
                let Ok(mut current) = owner.lock() else { break };
                match &current.idle {
                    Some((_, end)) if *end > Instant::now() => until = *end,
                    _ => {
                        current.idle.take();
                        current.timer.take();
                        break;
                    }
                }
            }
        }
    }
}
