package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.OriginalArrowInputReceiptCodec;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;

/** The terminal owner retires only the attempt-private Arrow segments of an elected, rejected input. */
final class RejectedArrowInputs implements Runnable {
    private record Slot(String root, ExactObjectRevision revision, String sha256) {}

    private final CatalogDescriptor catalog;
    private final List<Slot> slots;
    private final Runnable terminalOwner;
    private final Function<StorageType, ObjectStoreAccessorProvider> providers;
    private final Supplier<Map<String, String>> credentials;
    private int next;
    private boolean issued;

    RejectedArrowInputs(CatalogDescriptor catalog, SourceTableState source, Map<TaskRequest, ByteString> winners,
            Runnable terminalOwner, Function<StorageType, ObjectStoreAccessorProvider> providers,
            Supplier<Map<String, String>> credentials) {
        this.catalog = catalog;
        this.terminalOwner = terminalOwner;
        this.providers = providers;
        this.credentials = credentials;
        if (!source.datasetUri().startsWith("s3://") || !"lance".equals(catalog.provider()) || winners.isEmpty()) {
            throw new SecurityException("Rejected Blob input requires its original managed S3 deployment");
        }
        var originals = new ArrayList<Slot>();
        var distinct = new HashSet<String>();
        // Validate the entire roster, including all routes and versions, before any mutation.
        winners.forEach((task, bytes) -> {
            var fragment = OriginalArrowInputReceiptCodec.require(task, bytes.toByteArray());
            var options = task.getExecutionOptions();
            var output = options.getWrite().getOutputBinding();
            var binding = output.getLance();
            var unissued = task.toBuilder().setExecutionOptions(options.toBuilder().setWrite(
                    options.getWrite().toBuilder().setOutputBinding(output.toBuilder()
                            .setLance(binding.toBuilder().clearOriginalInputTask())))).build();
            var authority = OriginalArrowInputStorageAuthority.resolve(catalog, unissued);
            if (!source.datasetUri().equals(binding.getDatasetUri()) || binding.getExpectedReadVersion() != source.version()
                    || !binding.getSchemaFenceSha256().getDigest().equals(ByteString.copyFrom(source.schemaSha256()))
                    || !options.getWrite().getTargetTable().equals(catalog.name() + "." + source.key().table().schema()
                            + "." + source.key().table().table())
                    || !source.key().tenant().equals(task.getSecurity().getTenantId())
                    || !authority.equals(fragment.getIssuedTask().getStorageAuthority())) {
                throw new SecurityException("Changed rejected Arrow input authority");
            }
            var route = location(authority.getRootUri(), Map.of());
            for (var object : fragment.getObjectsList()) {
                var revision = ArtifactStorageAuthorityContract.decodeTypedRevision(object).orElseThrow();
                var relative = route.requireRevisionPath(StorageType.S3, revision);
                if (!relative.equals("segment-" + object.getOrdinal() + ".arrow")
                        || !distinct.add(object.getOpaqueUri())) {
                    throw new SecurityException("Rejected Arrow object differs from its original attempt slot");
                }
                originals.add(new Slot(authority.getRootUri(), revision,
                        HexFormat.of().formatHex(object.getChecksum().getDigest().toByteArray())));
            }
        });
        this.slots = List.copyOf(originals);
    }

    private ObjectLocation location(String root, Map<String, String> secrets) {
        var properties = catalog.properties();
        String prefix = "native.storage.s3.";
        return ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE, StorageType.S3, root,
                properties.get(prefix + "endpoint"), properties.get(prefix + "region"), secrets,
                Map.of("path-style-access", properties.get(prefix + "path-style-access")));
    }

    @Override public synchronized void run() {
        terminalOwner.run();
        try (var provider = providers.apply(StorageType.S3)) {
            if (provider.storageType() != StorageType.S3) throw new SecurityException("Different Arrow provider");
            var secrets = credentials.get();
            while (next < slots.size()) {
                terminalOwner.run();
                var slot = slots.get(next);
                var route = location(slot.root(), secrets);
                route.requireRevisionPath(StorageType.S3, slot.revision());
                var accessor = provider.accessor(route.profile());
                if (accessor.storageType() != StorageType.S3 || !accessor.supportsExactVersionReads()) {
                    throw new SecurityException("Rejected Arrow input requires exact S3 versions");
                }
                // A failed terminal callback may be resumed, but a possibly issued delete must never be repeated.
                boolean observe = issued;
                issued = true;
                var proof = observe
                        ? accessor.observeRevisionAbsence(route, slot.revision(), slot.sha256(), terminalOwner)
                                .orElseThrow(() -> new IOException("Original rejected Arrow version still present"))
                        : accessor.reclaimRevisionWithEvidence(route, slot.revision(), slot.sha256(), terminalOwner);
                terminalOwner.run();
                if (!proof.revision().equals(slot.revision()) || !proof.checksumSha256().equals(slot.sha256())) {
                    throw new SecurityException("Rejected Arrow retirement returned another object");
                }
                next++;
                issued = false;
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Original rejected Arrow retirement is unconfirmed", failure);
        }
    }
}
