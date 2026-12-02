package org.pangrova.table.maintenance;

import java.time.Duration;

public record RetentionPolicy(
    Duration retentionPeriod,
    String retentionColumn,
    RetentionAction action
) {}
