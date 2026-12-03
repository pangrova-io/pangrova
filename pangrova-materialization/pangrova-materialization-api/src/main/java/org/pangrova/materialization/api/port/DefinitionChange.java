package org.pangrova.materialization.api.port;

import org.pangrova.materialization.api.enums.MaterializationDefinitionOperation;
import org.pangrova.common.api.annotation.Experimental;

/** Distinguishes a definition-only alteration from an admitted replacement command. */
@Experimental
public sealed interface DefinitionChange permits DefinitionChange.Redefine, DefinitionChange.Replace {
    record Redefine() implements DefinitionChange {}

    record Replace(AttemptCommandIntent.Definition intent) implements DefinitionChange {
        public Replace {
            if (intent == null || intent.operation() != MaterializationDefinitionOperation.CREATE_OR_REPLACE) {
                throw new IllegalArgumentException("replacement requires its original REPLACE intent");
            }
        }
    }
}
