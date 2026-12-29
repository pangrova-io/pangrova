package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/** Only the authenticated, still unpublished target of one foreground INSERT. */
@Internal
public final class PaimonInitialInsert implements ConnectorContext, PaimonServingCatalog {
    private final Initial original;
    private final String actor;
    private final ConnectorQueryAuthority authority;
    private final Runnable requireCurrent;

    /** Bind an authenticated statement to its open query owner and exact registered declaration. */
    public PaimonInitialInsert(Initial original, ConnectorSession session, Runnable requireCurrent) {
        this.original = Objects.requireNonNull(original);
        actor = session.getUser();
        authority = session.getQueryAuthority().orElseThrow(PaimonInitialInsert::denied);
        if (actor == null || actor.isBlank() || authority.isClosed()
                || !original.root().tenant().equals(session.getProperties().get("tenant_id"))
                || !session.getCatalog().equals(Optional.of(original.root().deployment().catalog()))) throw denied();
        Objects.requireNonNull(requireCurrent);
        this.requireCurrent = () -> {
            if (authority.isClosed()) throw denied();
            requireCurrent.run();
        };
    }

    public Initial original() { return original; }
    public Runnable requireCurrent() { return requireCurrent; }

    /** A matching query ID cannot substitute for the creation owner's actual authority. */
    public void requireSession(ConnectorSession session) {
        if (!actor.equals(session.getUser()) || session.getQueryAuthority().orElse(null) != authority
                || authority.isClosed()) throw denied();
    }

    @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() {
        return Optional.empty();
    }

    private void check(SourceTableKey key) {
        var root = original.root();
        if (!root.tenant().equals(key.tenant()) || !root.schema().equals(key.table().schema())
                || !root.table().equals(key.table().table())) throw denied();
        requireCurrent.run();
    }

    @Override public Optional<Selected> select(SourceTableKey key, OptionalLong snapshot) {
        if (snapshot.isPresent()) throw denied();
        check(key);
        return Optional.empty();
    }

    @Override public Optional<Initial> initial(SourceTableKey key) {
        check(key);
        return Optional.of(original);
    }

    private static SecurityException denied() {
        return new SecurityException("Only the original unpublished Paimon INSERT target is available");
    }

    @Override public List<SchemaTableName> tables(String tenant) { throw denied(); }
    @Override public void pin(PaimonRetainedPublication publication, SnapshotPinOwner owner) { throw denied(); }
    @Override public void validate(PaimonRetainedPublication publication, SnapshotPinOwner owner) { throw denied(); }
    @Override public void revoke(PaimonRetainedPublication publication, SnapshotPinOwner owner) { throw denied(); }

    @Override public PaimonAcceptedRequest acceptedRequest(PaimonRetainedPublication publication,
            SnapshotPinOwner owner) { throw denied(); }

    @Override public List<CatalogObjectMembership.Receipt> members(PaimonRetainedPublication publication,
            SnapshotPinOwner owner, long start, int limit) { throw denied(); }

    @Override public List<PaimonRetainedFileRead> requireFiles(PaimonRetainedPublication publication,
            SnapshotPinOwner owner, List<PaimonRetainedFileRead.Candidate> candidates) { throw denied(); }
}
