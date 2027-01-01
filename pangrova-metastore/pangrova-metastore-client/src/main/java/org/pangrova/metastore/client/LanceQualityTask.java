package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.protocol.catalog.LanceQualityPin;
import org.pangrova.protocol.catalog.LanceQualityTaskContract;
import org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;

/** The borrowed quality task keeps its own approval and never acquires a protected SQL grant. */
public final class LanceQualityTask {
    private static final int ORDINARY = 0x4c515732;
    private static final int BLOB = 0x4c515733;

    private LanceQualityTask() {}

    public static ByteString approval(LanceQualityReaderClient.Pin pin, TaskRequest task) {
        var i = pin.request();
        if (!task.getAttempt().getQueryOrJobId().equals(i.childExecution())
                || !task.getSecurity().getTenantId().equals(i.source().tenant())
                || !task.getSecurity().getPrincipal().equals(i.principal())) throw denied();
        int stage = i.stage() == LanceQualityReaderClient.Stage.COUNTS ? 1 : 2;
        return LanceQualityTaskContract.prefix(task, stage, i.expressionSha256(), ByteString.copyFrom(i.body()),
                pin.revision(), pin.sha256());
    }

    public static LanceScalarTask.Evidence evidence(TaskRequest task, ByteString signed, ByteString input,
            LanceProtectedScalarSource.ExactFrameReader frames, Runnable live) throws IOException {
        var canonical = LanceQualityTaskContract.require(task, signed).substring(4);
        var split = task.getSplits(0);
        var pin = LanceQualityPin.decode(split.getFileDetail().getScanPartition().getLanceQualityPin());
        var projected = OrdinaryLanceScalarTaskContract.requirePlan(task.getSubstraitPlan(), split.getSourceId());
        if (input.size() > 96 * 1024) throw denied();
        try (var in = new DataInputStream(input.newInput())) {
            if (in.readInt() != (pin.blob() ? BLOB : ORDINARY) || !read(in, 2187).equals(canonical)) throw denied();
            var source = source(task, split, pin, canonical);
            long rows = in.readLong();
            long total = 0;
            for (var part : task.getSplitsList()) {
                var f = part.getFileDetail().getScanPartition();
                total = Math.addExact(total, f.hasVisibleRows() ? f.getVisibleRows() : f.getPhysicalRows());
            }
            if (rows < 0 || pin.blob() && rows == 0 || rows != total) throw denied();
            var manifest = ImmutableRootRefCodec.readObject(in);
            manifest.requireLimit(8L << 20);
            String prefix = URI.create(source.datasetUri()).getRawPath().substring(1) + "/";
            if (manifest.revision().provider() != StorageType.S3
                    || !manifest.revision().scopeSha256().equals(source.exactStorageScopeSha256())
                    || !pin.manifest().equals(manifest.contentSha256())
                    || !manifest.revision().objectKey().equals(prefix + "_pangrova/prepared/" + pin.fingerprint() + ".manifest")) {
                throw denied();
            }
            List<ObjectRef> files;
            if (pin.blob()) {
                var history = LanceProtectedTask.originalHistory(in, pin.version(), pin.fingerprint(), pin.manifest(), manifest);
                if (in.read() != -1) throw denied();
                live.run();
                files = LanceProtectedScalarSource.selectedBlob(task, source, manifest, history, frames, live);
            } else {
                files = ordinary(in, manifest, prefix, rows);
            }
            live.run();
            return new LanceScalarTask.Evidence(source.generation(), source.exactStorageScopeSha256(), rows,
                    manifest, files, projected);
        }
    }

    private static List<ObjectRef> ordinary(DataInputStream in, ObjectRef manifest, String prefix, long rows)
            throws IOException {
        int count = in.readUnsignedShort();
        if (count > 256 || count == 0 && rows > 0) throw denied();
        var files = new ArrayList<ObjectRef>();
        var keys = new HashSet<String>();
        for (int i = 0; i < count; i++) {
            var file = ImmutableRootRefCodec.readObject(in);
            file.requireLimit(64L << 20);
            String key = file.revision().objectKey();
            if (file.revision().provider() != manifest.revision().provider()
                    || !file.revision().scopeSha256().equals(manifest.revision().scopeSha256())
                    || !key.startsWith(prefix + "data/") || !key.endsWith(".lance") || !keys.add(key)) throw denied();
            files.add(file);
        }
        if (in.read() != -1) throw denied();
        return files;
    }

    private static SourcePublicationIntentCodec.SourceIdentity source(TaskRequest task, DataSplit split,
            LanceQualityPin pin, ByteString canonical) throws IOException {
        try (var header = new DataInputStream(canonical.newInput())) {
            int purpose = header.readUnsignedByte();
            byte[] expression = digest(header);
            try (var owner = new DataInputStream(read(header, 2048).newInput())) {
                // The exact parent anchor, certificate, enrollment and acceptance are already checked by Meta.
                for (int i = 0; i < 3; i++) read(owner, 1024);
                owner.readLong();
                digest(owner);
                owner.readLong();
                digest(owner);
                var tenant = text(owner, 1024);
                var principal = text(owner, 1024);
                if (!tenant.equals(task.getSecurity().getTenantId()) || !principal.equals(task.getSecurity().getPrincipal())
                        || owner.readLong() != pin.revision()) throw denied();
                var source = new SourcePublicationIntentCodec.SourceIdentity(text(owner, 1024), text(owner, 1024),
                        text(owner, 1024), text(owner, 1024), text(owner, 8192), text(owner, 8192), text(owner, 8192),
                        owner.readLong(), owner.readLong(), HexFormat.of().formatHex(digest(owner)));
                if (!source.tenant().equals(tenant) || !source.catalog().equals(split.getCatalog().getCatalogName())
                        || !split.getSourceId().equals(source.catalog() + "." + source.schema() + "." + source.table())
                        || !source.tableId().equals(split.getDataObjectId())
                        || !source.datasetUri().equals(split.getOpaqueLocation())
                        || source.deploymentRevision() != split.getCatalog().getCatalogRevision()
                        || !source.deploymentIncarnation().equals(split.getCatalog().getCatalogIncarnationId())
                        || owner.readLong() != pin.version()
                        || !text(owner, 128).equals(task.getAttempt().getQueryOrJobId())) throw denied();
                long token = owner.readLong(), rule = owner.readLong(), ruleRevision = owner.readLong();
                if (token <= 0 || rule <= 0 || ruleRevision < rule || owner.readUnsignedByte() != purpose
                        || !java.util.Arrays.equals(digest(owner), expression)) throw denied();
                switch (owner.readUnsignedByte()) {
                    case 0 -> { }
                    case 1 -> digest(owner);
                    default -> throw denied();
                }
                if (owner.read() != -1) throw denied();
                return source;
            }
        }
    }

    private static byte[] digest(DataInputStream in) throws IOException {
        byte[] bytes = new byte[32];
        in.readFully(bytes);
        return bytes;
    }

    private static String text(DataInputStream in, int max) throws IOException {
        var bytes = read(in, max);
        if (!bytes.isValidUtf8()) throw denied();
        return bytes.toStringUtf8();
    }

    private static ByteString read(DataInputStream in, int max) throws IOException {
        int n = in.readUnsignedShort();
        if (n < 1 || n > max) throw denied();
        byte[] b = new byte[n];
        in.readFully(b);
        return ByteString.copyFrom(b);
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Different original Lance quality evidence");
    }
}
