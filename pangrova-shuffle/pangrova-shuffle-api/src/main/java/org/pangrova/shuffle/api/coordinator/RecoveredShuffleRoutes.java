package org.pangrova.shuffle.api.coordinator;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.shuffle.api.ShuffleServerEndpoint;
import org.pangrova.shuffle.api.ShuffleServiceAddress;

import java.util.List;
import java.util.Objects;

/** Immutable provider routes without bearer capabilities or claim authority. */
@Experimental(reason = "Exact original exchange read recovery")
public record RecoveredShuffleRoutes(ShuffleServiceAddress control, List<ShuffleServerEndpoint> data) {
    public RecoveredShuffleRoutes {
        Objects.requireNonNull(control);
        data = List.copyOf(data);
        if (data.isEmpty()) throw new IllegalArgumentException("Original Shuffle has no data routes");
    }
}
