package org.pangrova.indexing.api.constants;

import org.pangrova.common.api.annotation.Experimental;

/** Canonical binary identity shared by the scalar artifact codec and publication authority. */
@Experimental
public final class ScalarIndexArtifactFormat {
    public static final String ID = "pangrova.index-file";
    public static final int MAJOR = 1;
    public static final int MINOR = 0;
    public static final String SCHEMA_SHA256 =
            "0505ea37ea32f59c6b216d3b4cb2c87e757e461859a6dc016ea3a19014cee7e6";

    private ScalarIndexArtifactFormat() {}
}
