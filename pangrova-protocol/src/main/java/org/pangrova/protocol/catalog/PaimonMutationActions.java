package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;

/** The action vocabulary of one exact fixed-primary-key SQL mutation. This value alone grants nothing. */
@Internal
public record PaimonMutationActions(PaimonFixedWriteMode mode, int mask) {
    public static final int INSERT = 1;
    public static final int UPDATE = 2;
    public static final int DELETE = 4;

    public PaimonMutationActions {
        if (mode == null || (mode != PaimonFixedWriteMode.PRIMARY_KEY_DELETE
                && mode != PaimonFixedWriteMode.PRIMARY_KEY_MERGE)
                || mask <= 0 || (mask & ~(INSERT | UPDATE | DELETE)) != 0
                || (mode == PaimonFixedWriteMode.PRIMARY_KEY_MERGE && (mask & (UPDATE | DELETE)) == (UPDATE | DELETE))
                || (mode == PaimonFixedWriteMode.PRIMARY_KEY_DELETE && mask != DELETE)) {
            throw new IllegalArgumentException("Invalid original fixed-PK statement actions");
        }
    }

    public String statementMode() {
        return mode == PaimonFixedWriteMode.PRIMARY_KEY_DELETE ? "DELETE" : "MERGE";
    }

    public int modeTag() {
        return mode == PaimonFixedWriteMode.PRIMARY_KEY_DELETE ? 1 : 2;
    }

    public static PaimonMutationActions decode(int mode, int mask) {
        return new PaimonMutationActions(switch (mode) {
            case 1 -> PaimonFixedWriteMode.PRIMARY_KEY_DELETE;
            case 2 -> PaimonFixedWriteMode.PRIMARY_KEY_MERGE;
            default -> throw new IllegalArgumentException("Invalid original fixed-PK mutation mode");
        }, mask);
    }

    public boolean includes(int action) {
        if (action != INSERT && action != UPDATE && action != DELETE) {
            throw new IllegalArgumentException("Expected one original mutation action");
        }
        return (mask & action) != 0;
    }
}
