package org.pangrova.protocol.catalog.enums;

/** Selected scalar-index wire form installed by qualified release evidence. */
public enum NativeScalarIndexReadProfile {
    SINGLE(1), OSS_SINGLE(1), EXACT_TWO(2), EXACT_THREE(3), EXACT_TWO_RESIDUAL(2);

    private final int contributors;

    NativeScalarIndexReadProfile(int contributors) {
        this.contributors = contributors;
    }

    /** A selected source cannot change the provider named by the signed role. */
    public boolean accepts(String datasetUri) {
        return datasetUri.startsWith(this == OSS_SINGLE ? "oss://" : "s3://");
    }

    /** The signed role requires exactly this many physical contributors. */
    public int contributors() {
        return contributors;
    }
}
