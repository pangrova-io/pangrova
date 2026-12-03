package org.pangrova.table.maintenance;

import org.pangrova.table.maintenance.enums.RetentionAction;

import java.time.Duration;

public record RetentionPolicy(
    Duration retentionPeriod,
    String retentionColumn,
    RetentionAction action
) {}
