package org.pangrova.protocol.catalog.enums;

/** Selected scalar-index wire form installed by qualified release evidence. */
public enum NativeScalarIndexReadProfile {
    SINGLE(1), EXACT_TWO(2), EXACT_THREE(3), EXACT_TWO_RESIDUAL(2);

    private final int contributors;

    NativeScalarIndexReadProfile(int contributors) {
        this.contributors = contributors;
    }

    /** The signed role requires exactly this many physical contributors. */
    public int contributors() {
        return contributors;
    }
}
