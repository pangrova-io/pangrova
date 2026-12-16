package org.pangrova.worker.enums;

/**
 * Concrete task admission resource owners and sealed identities with no resource owner.
 * A new owner kind must supply its own exact admission, completion and drain semantics.
 */
public enum TaskAdmissionOwnerKind {
    NATIVE_EXECUTION,
    SOURCE_PREPARATION,
    RECORDED_LANCE_PLANNING,
    RECORDED_LANCE_FINALIZATION,
    RETAINED_STAGE_FILE_READ,
    SEALED_WITHOUT_OWNER
}
