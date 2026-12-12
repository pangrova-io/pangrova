package org.pangrova.operations.enums;

/** Operation the deployment host was performing when the forward upgrade stopped. */
public enum NodeUpgradePhase {
    COMPATIBILITY, VERIFY_CURRENT, DRAIN, WAIT_TASKS, STOP, DEPLOY, START, VERIFY_TARGET, UNDRAIN
}
