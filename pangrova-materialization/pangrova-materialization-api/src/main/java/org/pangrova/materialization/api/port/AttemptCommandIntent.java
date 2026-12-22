package org.pangrova.materialization.api.port;

import org.pangrova.materialization.api.enums.MaterializationDefinitionOperation;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.identity.StrategyId;
import org.pangrova.materialization.api.exception.MaterializationException;

import static org.pangrova.common.validation.Preconditions.requireNonNullField;
import static org.pangrova.common.validation.Preconditions.requireText;

/** Stable requested operation, independent of a compiled plan or observed source snapshots. */
@Experimental
public sealed interface AttemptCommandIntent permits AttemptCommandIntent.Definition,
        AttemptCommandIntent.Refresh, AttemptCommandIntent.ModeChange, AttemptCommandIntent.NoWorkRefresh {

    /** One canonical parsed definition and all immutable options that determine its requested behavior. */
    record Definition(
            MaterializationDefinitionOperation operation,
            MaterializationKind kind,
            String canonicalSql,
            Principal definer,
            Set<String> groups,
            SecurityMode security,
            RefreshMode mode,
            Optional<StrategyId> strategy,
            Optional<TargetLag> targetLag,
            Map<String, String> sessionProperties,
            boolean ifNotExists) implements AttemptCommandIntent {
        public Definition {
            requireNonNullField(operation, "operation");
            requireNonNullField(kind, "kind");
            canonicalSql = requireText(canonicalSql, "canonicalSql");
            requireNonNullField(definer, "definer");
            groups = Set.copyOf(groups);
            requireNonNullField(security, "security");
            requireNonNullField(mode, "mode");
            requireNonNullField(strategy, "strategy");
            requireNonNullField(targetLag, "targetLag");
            sessionProperties = Map.copyOf(sessionProperties);
            if (operation == MaterializationDefinitionOperation.CREATE_OR_REPLACE && ifNotExists) {
                throw new IllegalArgumentException("replacement cannot be IF NOT EXISTS");
            }
            if (mode == RefreshMode.FULL && strategy.isPresent()) {
                throw MaterializationException.requestRejected(
                        "FULL refresh mode cannot carry an incremental strategy");
            }
        }

        /** Checks that persisted admission uses the same definition and options as the original request. */
        public void requireApplied(MaterializationObject header, DefinitionRevision definition) {
            if (header.kind() != kind || !definition.binding().canonicalSql().equals(canonicalSql)
                    || !header.definer().equals(definer) || !definition.definer().equals(definer)
                    || !definition.definerGroups().equals(groups) || header.securityMode() != security
                    || definition.securityMode() != security || header.refreshMode() != mode
                    || !header.incrementalStrategy().equals(strategy)
                    || !definition.sessionProperties().equals(sessionProperties)) {
                throw MaterializationException.requestRejected(
                        "persisted definition differs from its requested intent");
            }
        }
    }

    /** Ordinary refresh intent; the scheduled due instant is stable across lease reclaims. */
    record Refresh(TriggerKind trigger, Optional<Instant> due) implements AttemptCommandIntent {
        public Refresh {
            requireNonNullField(trigger, "trigger");
            requireNonNullField(due, "due");
            if ((trigger != TriggerKind.MANUAL && trigger != TriggerKind.SCHEDULED)
                    || (trigger == TriggerKind.SCHEDULED) != due.isPresent()) {
                throw new IllegalArgumentException("refresh intent requires a manual or exact scheduled due");
            }
        }
    }

    /** A manual refresh observed the exact existing source vector without executing a new attempt. */
    record NoWorkRefresh(String sourceVectorSha256) implements AttemptCommandIntent {
        public NoWorkRefresh {
            Sha256Digests.requireSha256(sourceVectorSha256, "original manual refresh source vector");
        }
    }

    /** Original requested mode and selected strategy, not re-resolved from a later head. */
    record ModeChange(RefreshMode mode, Optional<StrategyId> requestedStrategy,
            Optional<StrategyId> selectedStrategy) implements AttemptCommandIntent {
        public ModeChange {
            requireNonNullField(mode, "mode");
            requireNonNullField(requestedStrategy, "requestedStrategy");
            requireNonNullField(selectedStrategy, "selectedStrategy");
            if (mode == RefreshMode.FULL && (requestedStrategy.isPresent() || selectedStrategy.isPresent())
                    || requestedStrategy.isPresent() && !requestedStrategy.equals(selectedStrategy)) {
                throw new IllegalArgumentException("inconsistent requested refresh strategy");
            }
        }

        /** Compares the submitted request, independently of subsequent effective configuration. */
        public boolean matchesRequest(RefreshMode requestedMode, Optional<StrategyId> requested) {
            return mode == requestedMode && requestedStrategy.equals(requested);
        }
    }

    /**
     * Domain-separated versioned digest with explicit UTF-8 lengths and ordered collections.
     * Does not depend on JSON field order, platform formatting or the current catalog.
     */
    default String fingerprint(MaterializationId object, Principal requesting) {
        var digest = Sha256Digests.sha256();
        part(digest, "pangrova/materialization-command-intent/v1");
        part(digest, object.tenant().value());
        part(digest, Integer.toString(object.name().parts().size()));
        object.name().parts().forEach(value -> part(digest, value));
        part(digest, requesting.name());
        if (this instanceof Definition definition) {
            definitionParts(digest, definition);
        } else if (this instanceof Refresh refresh) {
            part(digest, "REFRESH");
            part(digest, refresh.trigger().name());
            optional(digest, refresh.due().map(Instant::toString));
        } else if (this instanceof NoWorkRefresh unchanged) {
            part(digest, "REFRESH_NO_WORK");
            part(digest, unchanged.sourceVectorSha256());
        } else if (this instanceof ModeChange change) {
            part(digest, "SET_REFRESH_MODE");
            part(digest, change.mode().name());
            optional(digest, change.requestedStrategy().map(StrategyId::value));
            optional(digest, change.selectedStrategy().map(StrategyId::value));
        } else {
            throw new IllegalStateException("unknown materialization intent");
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void definitionParts(MessageDigest digest, Definition definition) {
        part(digest, definition.operation().name());
        part(digest, definition.kind().name());
        part(digest, definition.canonicalSql());
        part(digest, definition.definer().name());
        part(digest, Integer.toString(definition.groups().size()));
        definition.groups().stream().sorted().forEach(group -> part(digest, group));
        part(digest, definition.security().name());
        part(digest, definition.mode().name());
        optional(digest, definition.strategy().map(StrategyId::value));
        optional(digest, definition.targetLag().map(lag -> lag.value().toString()));
        part(digest, Integer.toString(definition.sessionProperties().size()));
        definition.sessionProperties().entrySet().stream().sorted(Map.Entry.comparingByKey())
                .forEach(entry -> {
                    part(digest, entry.getKey());
                    part(digest, entry.getValue());
                });
        part(digest, Boolean.toString(definition.ifNotExists()));
    }

    private static void optional(MessageDigest digest, Optional<String> value) {
        part(digest, value.isPresent() ? "present" : "absent");
        value.ifPresent(item -> part(digest, item));
    }

    private static void part(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (!value.equals(new String(bytes, StandardCharsets.UTF_8))) {
            throw new IllegalArgumentException("command intent text must be valid Unicode");
        }
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }
}
