package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.NativeOriginalArrowInputAllocation;
import org.pangrova.connector.api.metadata.OriginalInputDefinitionScope;
import org.pangrova.connector.api.metadata.ScalarIndexPublicationMetadata.InvalidatedBtree;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableState;

import java.util.Objects;
import java.util.Optional;

/** Catalog definition ports consumed by the Lance connector across a plugin classloader. */
@Internal
public final class LanceSourceDefinitions {
    private LanceSourceDefinitions() { }

    /** Read only the declaration retired by this exact current ordinary write. */
    public interface BtreeInvalidation {
        InvalidatedBtree requireInvalidatedBtree(SourceSnapshot selected, String name);
    }

    public interface OrdinaryAppend {
        /** Read metadata for an independently observed scalar publication, without granting mutation. */
        default Optional<SourceSnapshot> currentObservedOssBtree(
                org.pangrova.connector.api.metadata.SourceTableKey key) {
            return Optional.empty();
        }

        /** Returns only the current, independently sealed ordinary OSS parent. */
        default Optional<SourceSnapshot> currentOssMutationTarget(
                org.pangrova.connector.api.metadata.SourceTableKey key) {
            return Optional.empty();
        }

        /** Recheck a selected parent before issuing each exact metadata request. */
        default SourceSnapshot requireCurrentOssMutationTarget(
                org.pangrova.connector.api.metadata.AcceptedSourceSnapshot expected) {
            throw new UnsupportedOperationException("The original OSS mutation target is unavailable");
        }

        AppendBase reopenOrdinaryAppendBase(SourceTableState original);
    }

    public interface Blob {
        void createInitialOssBlobDefinition(OriginalInputDefinitionScope scope,
                SourceTableState table, NativeOriginalArrowInputAllocation original);
        Optional<SourceTableState> loadInitialOssBlobDefinition(OriginalInputDefinitionScope scope);
        Optional<SourceSnapshot> loadOriginalOssBlobAppendDefinition(OriginalInputDefinitionScope scope);

        default SourceSnapshot reopenOriginalOssBlobReadDefinition(OriginalInputDefinitionScope scope, long version) {
            throw new UnsupportedOperationException("Exact historical OSS Blob read is not installed");
        }
    }

    public interface RealtimeInitialization {
        SourceSnapshot reopenRealtimeInitializationSource(SourceTableState selector, String executionId,
                String principal, byte[] authorizationScope);
    }

    /** Read an accepted, independently verified merged generation by its exact table identity. */
    public interface RealtimeMergedBase {
        Optional<SourceSnapshot> reopenRealtimeMergedBase(SourceTableState selected);
    }

    public record AppendBase(SourceSnapshot snapshot, CatalogObjectMembership.ExactReceipt manifest) {
        public AppendBase {
            Objects.requireNonNull(snapshot);
            Objects.requireNonNull(manifest);
            var ref = snapshot.reference();
            if (ref.version() <= 0 || manifest.revision().provider()
                    != StorageObjectScope.requireRemoteProvider(ref.datasetUri())
                    || !manifest.uri().equals(ref.datasetUri() + "/" + ref.manifestRelativePath())
                    || manifest.revision().sizeBytes() != ref.manifestSize()
                    || !manifest.sha256().equals(java.util.HexFormat.of().formatHex(ref.manifestSha256()))) {
                throw new IllegalArgumentException("Ordinary APPEND differs from the original accepted base");
            }
            manifest.toMembershipReceipt(new CatalogObjectMembership.Scope(
                    ref.exactRevisionScopeSha256(), ref.datasetUri()));
        }
    }
}
