package org.pangrova.server.coordinator.recovery;

/**
 * Functional interface for SOP recovery actions.
 */
@FunctionalInterface
public interface RecoveryAction {

    void execute(ErrorContext context);
}
