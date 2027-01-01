package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;

import static org.pangrova.protocol.catalog.LiteralInsertTask.digest;
import static org.pangrova.protocol.catalog.LiteralInsertTask.text;

/** Signed source commitments in unsigned table-ID order, never a standalone read grant. */
@Internal
public record RemoteShuffleSources(List<Source> inputs, String tenant, String principal, String workerId) {
    public RemoteShuffleSources {
        inputs = List.copyOf(inputs);
    }

    public record Source(UUID uuid, long snapshot, long authorizationRevision, long catalogRevision,
            long headRevision, ByteString head, ByteString membership, String catalog, String incarnation,
            String schema, String table) {}

    static RemoteShuffleSources decode(ByteBuffer data, boolean multiple, int maximum) {
        if (!data.hasRemaining()) throw denied();
        int count = 1;
        if (multiple) {
            count = Byte.toUnsignedInt(data.get());
            if (count < 2 || count > maximum) throw denied();
        } else {
            digest(data); // Native producer partition commitment, also present for the single-source exchange.
        }
        var sources = new ArrayList<Source>(count);
        var names = new HashSet<List<String>>();
        var memberships = new HashSet<ByteString>();
        var catalogs = new java.util.HashMap<String, Source>();
        for (int i = 0; i < count; i++) {
            if (data.remaining() < 6 * Long.BYTES) throw denied();
            long snapshot = data.getLong();
            long authorization = data.getLong();
            long revision = data.getLong();
            var uuid = new UUID(data.getLong(), data.getLong());
            long headRevision = data.getLong();
            if (snapshot <= 0 || authorization <= 0 || revision <= 0 || headRevision <= 0
                    || uuid.equals(new UUID(0, 0))) throw denied();
            if (i > 0) {
                var previous = sources.get(i - 1);
                if (authorization != previous.authorizationRevision() || !before(previous.uuid(), uuid)) throw denied();
            }
            var source = new Source(uuid, snapshot, authorization, revision, headRevision, digest(data), digest(data),
                    text(data), text(data), text(data), text(data));
            if (!names.add(List.of(source.catalog(), source.schema(), source.table()))
                    || !memberships.add(source.membership())) throw denied();
            var deployment = catalogs.putIfAbsent(source.catalog(), source);
            if (deployment != null && (!source.incarnation().equals(deployment.incarnation())
                    || source.catalogRevision() != deployment.catalogRevision())) throw denied();
            sources.add(source);
        }
        String tenant = text(data);
        String principal = text(data);
        digest(data); // Acceptance is authenticated with the execution owner, attempt and seal by MetaServer.
        String worker = text(data);
        if (data.remaining() <= 2 * Long.BYTES || data.getLong() == 0 || data.getLong() <= 0) throw denied();
        return new RemoteShuffleSources(sources, tenant, principal, worker);
    }

    void require(TaskRequest task) {
        if (!tenant.equals(task.getSecurity().getTenantId()) || !principal.equals(task.getSecurity().getPrincipal())) {
            throw denied();
        }
        if (inputs.size() > 1 && (task.getExchangeInputsCount() == 0 || task.getSplitsCount() != 0)) throw denied();
        if (task.getExchangeInputsCount() != 0) return;
        var source = inputs.get(0);
        String qualifiedName = String.join(".", source.catalog(), source.schema(), source.table());
        if (task.getSplitsCount() == 0) {
            // An empty producer partition still scans the one original relation, never a different table.
            var root = ManagedReadPlan.parse(task.getSubstraitPlan()).getRelations(0).getRoot().getInput();
            for (var rel : SubstraitRelationLayout.relations(root)) {
                if (rel.hasRead()) ManagedReadPlan.requireNamedTable(rel.getRead(), qualifiedName);
            }
        }
        for (var split : task.getSplitsList()) {
            var deployment = split.getCatalog();
            if (!deployment.getCatalogName().equals(source.catalog())
                    || !deployment.getCatalogIncarnationId().equals(source.incarnation())
                    || deployment.getCatalogRevision() != source.catalogRevision()
                    || !split.getSourceId().equals(qualifiedName)
                    || split.getFileDetail().getIceberg().getSnapshotId() != source.snapshot()) throw denied();
        }
    }

    private static boolean before(UUID left, UUID right) {
        int order = Long.compareUnsigned(left.getMostSignificantBits(), right.getMostSignificantBits());
        return order < 0 || order == 0 && Long.compareUnsigned(left.getLeastSignificantBits(), right.getLeastSignificantBits()) < 0;
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Invalid original remote Shuffle source roster");
    }
}
