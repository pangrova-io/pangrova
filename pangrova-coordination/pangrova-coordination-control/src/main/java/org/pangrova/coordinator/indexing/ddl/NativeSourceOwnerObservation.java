package org.pangrova.coordinator.indexing.ddl;

import java.util.Objects;
import java.util.Optional;

/** Retained Native source evidence; absence is never proof of another incarnation. */
public record NativeSourceOwnerObservation(
        State state, Optional<String> identity, Optional<String> selectedIdentity) {

    public enum State { QUALIFIED, CHANGED, UNAVAILABLE }

    public NativeSourceOwnerObservation {
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(identity, "identity");
        Objects.requireNonNull(selectedIdentity, "selectedIdentity");
        boolean qualified = state == State.QUALIFIED;
        if (qualified != identity.isPresent() || qualified != selectedIdentity.isPresent()) {
            throw new IllegalArgumentException("Only qualified evidence has owner and selected identities");
        }
    }

    static NativeSourceOwnerObservation qualified(String identity, String selectedIdentity) {
        return new NativeSourceOwnerObservation(State.QUALIFIED, Optional.of(identity), Optional.of(selectedIdentity));
    }

    static NativeSourceOwnerObservation changed() {
        return new NativeSourceOwnerObservation(State.CHANGED, Optional.empty(), Optional.empty());
    }

    static NativeSourceOwnerObservation unavailable() {
        return new NativeSourceOwnerObservation(State.UNAVAILABLE, Optional.empty(), Optional.empty());
    }
}
