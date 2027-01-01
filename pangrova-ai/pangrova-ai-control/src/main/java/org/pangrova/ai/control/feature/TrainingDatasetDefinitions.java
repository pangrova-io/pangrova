package org.pangrova.ai.control.feature;

import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.api.annotation.Internal;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

/** Durable version admission and its ordered retained sources. */
@Internal
public interface TrainingDatasetDefinitions {
    /** The original ordinary Lance version and its reverse hold commit in the Dataset group. */
    interface OrdinaryLanceHolds {
        Version confirmOrdinaryLanceHold(Key key, Intent intent, DatasetSourceHold member,
                Runnable verifySelection, Instant now);

        /** False only for an existing external pin. A missing or changed owner must fail. */
        boolean validateOrdinaryLanceHold(Version version, DatasetSourceHold member);
    }

    /** Enroll every retained source atomically with the immutable catalog version. */
    Version createWithSources(TrainingDatasetVersion version, Definition definition,
            List<DatasetSourceHold> holds, boolean ifNotExists, Instant now);

    Optional<Version> find(Key key);

    /** Retrieve the complete nonempty canonical bounded list of retained sources. */
    List<SourceHoldStatus> sourceHolds(Key key);

    /** Persist the exact reauthorized intent before any connector effect. */
    Version reservePublication(Key key, Intent intent, Instant now);

    /** Confirm only the selected retained member under its original publication intent. */
    Version confirmSourceHold(Key key, Intent intent, DatasetSourceHold hold,
            Consumer<DatasetSourceHold> effect, Instant now);
}
