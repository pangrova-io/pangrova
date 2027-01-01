package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/** The original declaration and, when present, exact accepted parent of a foreground INSERT. */
@Internal
public final class PaimonInsertContext implements PaimonServingCatalog.InsertContext {
    private final Initial original;
    private final Optional<Selected> parent;
    private final String actor;
    private final ConnectorQueryAuthority authority;
    private final Runnable requireCurrent;

    /** Bind an authenticated statement to its open query owner and exact registered declaration. */
    public PaimonInsertContext(Initial original, Optional<PaimonRetainedPublication> published,
            ConnectorSession session, Runnable requireCurrent) {
        this.original = Objects.requireNonNull(original);
        this.parent = published.map(head -> {
            if (!head.root().equals(original.root()) || head.revision().equals(original.revision())) throw denied();
            return new Selected(head, original.seed(), original.declaration());
        });
        actor = session.getUser();
        authority = session.getQueryAuthority().orElseThrow(PaimonInsertContext::denied);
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
    @Override public void requireSession(ConnectorSession session) {
        if (session == null || !actor.equals(session.getUser()) || session.getQueryAuthority().orElse(null) != authority
                || authority.isClosed()) throw denied();
    }

    @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() {
        return Optional.empty();
    }

    private void check(ConnectorSession session, SourceTableKey key) {
        requireSession(session);
        var root = original.root();
        if (!root.tenant().equals(session.getProperties().get("tenant_id"))
                || !session.getCatalog().equals(Optional.of(root.deployment().catalog()))
                || !root.tenant().equals(key.tenant()) || !root.schema().equals(key.table().schema())
                || !root.table().equals(key.table().table())) throw denied();
        requireCurrent.run();
    }

    @Override public Optional<Selected> select(ConnectorSession session, SourceTableKey key, OptionalLong snapshot) {
        check(session, key);
        if (snapshot.isPresent() && (parent.isEmpty()
                || snapshot.getAsLong() != parent.orElseThrow().publication().snapshot())) throw denied();
        return parent;
    }

    @Override public Optional<Initial> initial(ConnectorSession session, SourceTableKey key) {
        check(session, key);
        return parent.isEmpty() ? Optional.of(original) : Optional.empty();
    }

    private static SecurityException denied() {
        return new SecurityException("Only the original Paimon INSERT target is available");
    }

    @Override public List<SchemaTableName> tables(ConnectorSession session, String tenant) { throw denied(); }
    @Override public void pin(ConnectorSession session,
            PaimonRetainedPublication publication, SnapshotPinOwner owner) { throw denied(); }
    @Override public void validate(ConnectorSession session,
            PaimonRetainedPublication publication, SnapshotPinOwner owner) { throw denied(); }
    @Override public void revoke(ConnectorSession session,
            PaimonRetainedPublication publication, SnapshotPinOwner owner) { throw denied(); }

    @Override public PaimonAcceptedRequest acceptedRequest(ConnectorSession session,
            PaimonRetainedPublication publication,
            SnapshotPinOwner owner) { throw denied(); }

    @Override public List<CatalogObjectMembership.Receipt> members(ConnectorSession session,
            PaimonRetainedPublication publication,
            SnapshotPinOwner owner, long start, int limit) { throw denied(); }

    @Override public List<PaimonRetainedFileRead> requireFiles(ConnectorSession session,
            PaimonRetainedPublication publication,
            SnapshotPinOwner owner, List<PaimonRetainedFileRead.Candidate> candidates) { throw denied(); }
}
