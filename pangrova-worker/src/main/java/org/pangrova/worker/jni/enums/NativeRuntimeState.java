package org.pangrova.worker.jni.enums;

/** Process-local lifecycle of the Worker JNI runtime. */
public enum NativeRuntimeState {
    STOPPED,
    STARTING,
    READY,
    DRAINING,
    DRAIN_FAILED,
    FINALIZED
}
