package org.pangrova.connector.paimon;

import org.pangrova.connector.api.data.ConnectorPageSink;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonTaskReadAccess;

import java.nio.file.Path;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;

/** Task-local exact write resources. No shared mutable table lookup, new owner or provider-specific transport. */
final class PaimonIssuedWorkerResources implements ConnectorPageSinkProvider {
    private static final int MEMBER_PAGE_SIZE = 256;

    private final OriginalSdkWriteAdmission.PaimonAppend admission;
    private final PaimonOutputTableHandle handle;
    private final ConnectorSession session;
    private final PaimonTaskReadAccess authority;
    private final ObjectLocation location;
    private final Path drafts;
    private final long spoolLimit;
    private final PaimonIssuedPageSink.Permit permit;

    PaimonIssuedWorkerResources(OriginalSdkWriteAdmission.PaimonAppend admission, PaimonOutputTableHandle handle,
            ConnectorSession session, PaimonTaskReadAccess authority, ObjectLocation location, Path drafts,
            long spoolLimit) {
        this.admission = Objects.requireNonNull(admission);
        this.handle = Objects.requireNonNull(handle);
        this.session = Objects.requireNonNull(session);
        this.authority = Objects.requireNonNull(authority);
        this.location = Objects.requireNonNull(location);
        this.drafts = Objects.requireNonNull(drafts);
        if (spoolLimit <= 0 || spoolLimit > PaimonWriteStage.MAX_SPOOL_BYTES) {
            throw new IllegalArgumentException("Invalid Paimon original Worker spool bound");
        }
        this.spoolLimit = spoolLimit;
        permit = new PaimonIssuedPageSink.Permit(admission.original());
    }

    @Override public ConnectorPageSink createPageSink(ConnectorTransactionHandle transaction,
            ConnectorSession current, ConnectorOutputTableHandle output) {
        return create(current, output, "INSERT");
    }

    private ConnectorPageSink create(ConnectorSession current, ConnectorOutputTableHandle output, String mode) {
        if (!session.equals(current) || !handle.equals(output) || !mode.equals(handle.writeMode())) {
            throw new IllegalArgumentException("Paimon sink differs from the bound original task");
        }
        admission.requireOriginal(authority);
        var selected = admission.selection();
        var parent = selected.parent().map(ignored -> admission.parent(authority));
        if (!parent.map(request -> request.accepted()).equals(selected.parent())) {
            throw new IllegalStateException("Paimon borrowed parent differs from the original task");
        }
        var members = selected.parent().map(this::members)
                .orElseGet(() -> List.<CatalogObjectMembership.Receipt>of().iterator());
        try {
            if (admission instanceof OriginalSdkWriteAdmission.PaimonFixed fixed) {
                return PaimonIssuedPageSink.openFixed(permit, fixed, authority, handle, parent, members, location,
                        () -> ObjectStoreProviders.openExplicit(location.profile()), drafts, spoolLimit);
            }
            return PaimonIssuedPageSink.open(permit, handle, selected.seed(), parent, members, location,
                    () -> ObjectStoreProviders.openExplicit(location.profile()),
                    drafts, spoolLimit);
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot open original Paimon task sink", failure);
        }
    }

    @Override public ConnectorPageSink createDeletePageSink(ConnectorTransactionHandle transaction,
            ConnectorSession current, ConnectorOutputTableHandle output) {
        return create(current, output, "DELETE");
    }

    @Override public org.pangrova.connector.api.data.MutationPageSink createMergePageSink(
            ConnectorTransactionHandle transaction, ConnectorSession current, ConnectorOutputTableHandle output) {
        return (org.pangrova.connector.api.data.MutationPageSink) create(current, output, "MERGE");
    }

    private Iterator<CatalogObjectMembership.Receipt> members(PaimonRetainedPublication parent) {
        if (parent.memberCount() > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS) {
            throw new IllegalArgumentException("Paimon original parent exceeds the SDK membership bound");
        }
        return new Iterator<>() {
            private long offset;
            private Iterator<CatalogObjectMembership.Receipt> page =
                    List.<CatalogObjectMembership.Receipt>of().iterator();

            @Override public boolean hasNext() { return offset < parent.memberCount(); }

            @Override public CatalogObjectMembership.Receipt next() {
                if (!hasNext()) throw new NoSuchElementException();
                if (!page.hasNext()) {
                    int count = (int) Math.min(MEMBER_PAGE_SIZE, parent.memberCount() - offset);
                    var next = admission.members(authority, offset, count);
                    if (next.size() != count) {
                        throw new IllegalStateException("Paimon original task membership is incomplete");
                    }
                    page = next.iterator();
                }
                offset++;
                return page.next();
            }
        };
    }
}
