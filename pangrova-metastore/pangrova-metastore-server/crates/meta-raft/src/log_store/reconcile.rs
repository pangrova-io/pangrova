//! Reconcile durable log markers with the applied replica before joining a group.
use super::{ioerr, startup, CanonicalLogCodec, LogCodec, LogStoreReader, Marker, StartupRelation};
use meta_storage::Family;
use openraft::entry::RaftEntry;
use std::io;

impl LogStoreReader<crate::codec::MetaConfig, CanonicalLogCodec> {
    pub(crate) async fn verify_startup_state(
        &self,
        state: &crate::replica::StartupStateReader,
    ) -> io::Result<StartupRelation> {
        let applied = state.applied_for(self.0 .0.db.clone()).await?;
        self.0
            .run(move |s, _| {
                let view = s.db.read_view().map_err(ioerr)?;
                let m = s.meta(&view)?;
                let committed = s.read_id(&view, Marker::Committed)?;
                let vote = s.vote_at(&view)?;
                let exact = |i| s.read_entry(&view, i).map(|e| e.log_id());
                let result =
                    startup::validate(m.first, m.last, m.purged, committed, applied, exact)
                        .and_then(|relation| {
                            let boundary = [m.first, m.last, m.purged, committed, applied]
                                .into_iter()
                                .flatten()
                                .max_by_key(|id| id.leader_id);
                            // Only the original signed, not-yet-committed membership
                            // entry can predate persistence of an election vote.
                            let mut signed_initial = false;
                            if let Some(id) =
                                boundary.filter(|id| id.leader_id.term == 0 && id.index == 0)
                            {
                                if m.first == Some(id)
                                    && m.last == Some(id)
                                    && m.purged.is_none()
                                    && committed.is_none()
                                    && applied.is_none()
                                {
                                    use meta_protocol::{
                                        group::provision::{
                                            GroupBootstrapMarker, GROUP_BOOTSTRAP_KEY,
                                        },
                                        root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
                                    };
                                    if let openraft::entry::EntryPayload::Membership(membership) =
                                        s.read_entry(&view, 0)?.payload
                                    {
                                        let stored = crate::codec::stored_from_library(
                                            &openraft::StoredMembership::new(Some(id), membership),
                                        );
                                        let limits = s.codec.membership_limits();
                                        let root = view
                                            .read(Family::HardState, ROOT_GENESIS_KEY)
                                            .map_err(ioerr)?;
                                        let target = view
                                            .read(Family::HardState, GROUP_BOOTSTRAP_KEY)
                                            .map_err(ioerr)?;
                                        signed_initial = match (root, target) {
                                            (Some(raw), None) => {
                                                let marker = RootGenesisCommitment::decode(&raw)
                                                    .map_err(ioerr)?;
                                                marker.committed_at.is_none()
                                                    && marker
                                                        .require_initial_membership(&stored, limits)
                                                        .is_ok()
                                            }
                                            (None, Some(raw)) => {
                                                let marker = GroupBootstrapMarker::decode(&raw)
                                                    .map_err(ioerr)?;
                                                marker.committed_at.is_none()
                                                    && marker
                                                        .require_initial_membership(&stored, limits)
                                                        .is_ok()
                                            }
                                            _ => false,
                                        };
                                    }
                                }
                            }
                            startup::validate_vote(vote, boundary, signed_initial)?;
                            Ok(relation)
                        });
                if result.is_err() {
                    s.db.quarantine();
                }
                result
            })
            .await
    }
}
