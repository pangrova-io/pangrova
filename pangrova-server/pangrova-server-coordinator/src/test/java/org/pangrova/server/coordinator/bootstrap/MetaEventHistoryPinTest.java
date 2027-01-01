package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.LanceClosedDataFile;
import org.pangrova.protocol.meta.v1.RealtimeEventPublicationObservation;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetaEventHistoryPinTest {
    private static DdlOwner owner(String incarnation, long token, long end, long revision) {
        return new DdlOwner(new ExecutionAnchor("history", "coordinator", incarnation, token,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(end)), "ab".repeat(32), revision);
    }

    @Test
    void aRenewalCannotReplaceTheOriginalExecutionOrEnrollment() {
        var original = owner("one", 7, 30, 2);
        assertTrue(MetaEventHistoryPin.sameAuthority(original, owner("one", 7, 60, 2)));
        assertFalse(MetaEventHistoryPin.sameAuthority(original, owner("one", 7, 20, 2)));
        assertFalse(MetaEventHistoryPin.sameAuthority(original, owner("two", 7, 60, 2)));
        assertFalse(MetaEventHistoryPin.sameAuthority(original, owner("one", 8, 60, 2)));
        assertFalse(MetaEventHistoryPin.sameAuthority(original, owner("one", 7, 60, 3)));
    }

    @Test
    void reopeningMayChangeTheObservationButNotOriginalManifestOrDeclaration() {
        var manifest = LanceClosedDataFile.newBuilder().setObjectKey("private/base.manifest")
                .setVersionId("original").setSizeBytes(100).build();
        var base = RealtimeEventPublicationObservation.newBuilder()
                .setCurrentEventStep(ByteString.copyFromUtf8("original declaration"))
                .setGeneration(1).setTableId("table").setManifest(manifest).build();
        var observed = base.toBuilder().setObservedAt(AnchorInstant.newBuilder().setEpochSecond(60).setNano(0));
        assertTrue(MetaEventHistoryPin.sameOriginal(base, observed.build()));
        assertFalse(MetaEventHistoryPin.sameOriginal(base, observed.clone().setTableId("replacement").build()));
        assertFalse(MetaEventHistoryPin.sameOriginal(base, observed.clone().clearCurrentEventStep().build()));
        assertFalse(MetaEventHistoryPin.sameOriginal(base, observed.clone().setGeneration(2).build()));
        assertFalse(MetaEventHistoryPin.sameOriginal(base, observed.clone()
                .setManifest(manifest.toBuilder().setVersionId("new")).build()));
        assertFalse(MetaEventHistoryPin.sameOriginal(base, observed.clone().setMergedData(manifest).build()));
        var data = manifest.toBuilder().setObjectKey("private/data/part.lance").setVersionId("v3-data").build();
        var merged = base.toBuilder().setRows(7).setMergedData(data).build();
        assertTrue(MetaEventHistoryPin.sameOriginal(merged, observed.clone().setRows(7).setMergedData(data).build()));
        assertFalse(MetaEventHistoryPin.sameOriginal(merged, merged.toBuilder().setRows(8).build()));
        assertFalse(MetaEventHistoryPin.sameOriginal(merged, merged.toBuilder()
                .setMergedData(data.toBuilder().setVersionId("replacement")).build()));
    }
}
