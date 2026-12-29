package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.importing.StageImportAccess.Attempt;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class MetaStagePreparationsTest {
    // Original V2 seal produced by StageImportPreparationDispatcher for the Rust apply vector.
    private static final String SEAL =
                "0a4408021a20f2c3a8c15e062f0d6cb82aaf8d9a5753040f11fe358a0773b4d90546ddf0ed1d221e61692d6e617469"
                + "76652d66756e6374696f6e2d7265736f757263652d723312d2010a3173746167652d696d706f72743a303130313031"
                + "30312d303130312d303130312d303130312d30313031303130313031303120013081808080103a3173746167652d73"
                + "6f757263652d31313131313131312d313131312d313131312d313131312d31313131313131313131313140064a120a"
                + "05636f6f7264120770726f63657373180b524c0a2432323232323232322d323232322d323232322d323232322d3232"
                + "32323232323232323232122433333333333333332d333333332d333333332d333333332d3333333333333333333333"
                + "331a2408011220159a160aa19d5e0543cbc74f4c1e9ba85f3101a30dba2759573f118f4fcd899e20d09d25";

    private static Attempt attempt(StageImportManifest manifest, String worker) {
        return new Attempt(manifest.executionId(), "stage-source-11111111-1111-1111-1111-111111111111", worker,
                "22222222-2222-2222-2222-222222222222", "33333333-3333-3333-3333-333333333333",
                "coord", "process", 11, 6, 610000,
                "159a160aa19d5e0543cbc74f4c1e9ba85f3101a30dba2759573f118f4fcd899e", manifest.publicationMode());
    }

    @Test
    void retainedOriginalBindsTheAttemptAndRouteAcrossRecovery() {
        var source = new StageImportManifest.Source("p/a", "v1", "etag", 9);
        var manifest = MetaStageImportIntentsTest.original().manifest(Instant.ofEpochSecond(10), List.of(source));
        var attempt = attempt(manifest, "w1");
        var eventId = UUID.fromString("44444444-4444-4444-4444-444444444444");
        var raw = HexFormat.of().parseHex(SEAL);
        var event = new TaskStateEvent(new JournalEventContext(eventId, 10000, "coord"), manifest.executionId(),
                attempt.taskId(), attempt.workerId(), "SCHEDULED", 0, 0,
                new TaskIssuance("worker-host", 8080, "process", 11, raw));
        var bytes = MetaStagePreparations.encode(manifest, source, attempt, event, 8443);
        assertThat(HexFormat.of().formatHex(Sha256Digests.sha256().digest(bytes.toByteArray())))
                .isEqualTo("318a8d6cd8335b27427edcaad3be2145c25ec74bd60b2e330db866371f78736e");
        var recovered = MetaStagePreparations.decode(manifest, attempt, bytes);
        assertThat(recovered.original().admissionSeal()).isEqualTo(raw);
        assertThat(recovered.original().eventId()).isEqualTo(eventId);
        assertThat(recovered.workerHost()).isEqualTo("worker-host");
        assertThat(recovered.workerHttpPort()).isEqualTo(8080);
        assertThatThrownBy(() -> MetaStagePreparations.decode(manifest, attempt(manifest, "w2"), bytes))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> MetaStagePreparations.decode(manifest, attempt, bytes.substring(0, bytes.size() - 1)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> MetaStagePreparations.decode(manifest, attempt,
                bytes.concat(ByteString.copyFromUtf8("x"))))
                .isInstanceOf(IllegalStateException.class);
        var changed = new StageImportManifest.Source("p/a", "v2", "etag", 9);
        assertThatThrownBy(() -> MetaStagePreparations.encode(manifest, changed, attempt, event, 8443))
                .isInstanceOf(IllegalStateException.class);
    }
}
