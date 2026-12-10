package org.pangrova.connector.api.compaction.codec;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

/**
 * Canonical JSON serialization for compaction plan pages and their components.
 * The codec preserves exact field values for durable persistence and replay.
 */
@Internal
public final class CompactionPlanPageCodec {

    private CompactionPlanPageCodec() {}

    public static String toJson(CompactionPlanPage page) {
        return CanonicalJsonMapper.writeValueAsStringUnchecked(pageToMap(page));
    }

    /**
     * Deserializes a compaction plan page from its JSON representation.
     *
     * @param json JSON string
     * @return deserialized compaction plan page
     * @throws IllegalArgumentException if the JSON is malformed
     */
    @SuppressWarnings("unchecked")
    public static CompactionPlanPage fromJson(String json) {
        try {
            var map = (Map<String, Object>) CanonicalJsonMapper.readValue(json, Map.class);
            return pageFromMap(map);
        } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
            throw new IllegalArgumentException("Malformed compaction plan page JSON", failure);
        }
    }

    private static Map<String, Object> pageToMap(CompactionPlanPage page) {
        var map = new LinkedHashMap<String, Object>();
        map.put("cursor", cursorToMap(page.cursor()));
        map.put("groups", page.groups().stream().map(CompactionPlanPageCodec::groupToMap).toList());
        map.put("next", page.next().map(CompactionPlanPageCodec::cursorToMap).orElse(null));
        return map;
    }

    private static CompactionPlanPage pageFromMap(Map<String, Object> map) {
        var cursor = cursorFromMap(asMap(map.get("cursor")));
        var groupsList = asList(map.get("groups"));
        var groups = new ArrayList<CompactionPlan.Group>(groupsList.size());
        for (var item : groupsList) {
            groups.add(groupFromMap(asMap(item)));
        }
        var nextObj = map.get("next");
        var next = nextObj == null ? Optional.<CompactionPlanPage.Cursor>empty()
                : Optional.of(cursorFromMap(asMap(nextObj)));
        return new CompactionPlanPage(cursor, List.copyOf(groups), next);
    }

    private static Map<String, Object> cursorToMap(CompactionPlanPage.Cursor cursor) {
        var map = new LinkedHashMap<String, Object>();
        map.put("plan", planToMap(cursor.plan()));
        map.put("ordinal", cursor.ordinal());
        map.put("token", cursor.token().orElse(null));
        return map;
    }

    private static CompactionPlanPage.Cursor cursorFromMap(Map<String, Object> map) {
        var plan = planFromMap(asMap(map.get("plan")));
        long ordinal = asLong(map.get("ordinal"));
        var tokenObj = map.get("token");
        var token = tokenObj == null ? Optional.<String>empty() : Optional.of(asString(tokenObj));
        return new CompactionPlanPage.Cursor(plan, ordinal, token);
    }

    private static Map<String, Object> planToMap(CompactionPlan plan) {
        var map = new LinkedHashMap<String, Object>();
        map.put("run", runToMap(plan.run()));
        map.put("table", tableIdentityToMap(plan.table()));
        map.put("source", versionTokenToMap(plan.source()));
        map.put("fingerprint", plan.fingerprint());
        map.put("budget", budgetToMap(plan.budget()));
        return map;
    }

    private static CompactionPlan planFromMap(Map<String, Object> map) {
        var run = runFromMap(asMap(map.get("run")));
        var table = tableIdentityFromMap(asMap(map.get("table")));
        var source = versionTokenFromMap(asMap(map.get("source")));
        var fingerprint = asString(map.get("fingerprint"));
        var budget = budgetFromMap(asMap(map.get("budget")));
        return new CompactionPlan(run, table, source, fingerprint, budget);
    }

    private static Map<String, Object> runToMap(ConnectorMaintenanceRun run) {
        var map = new LinkedHashMap<String, Object>();
        map.put("tableId", run.tableId().toString());
        map.put("runId", run.runId().toString());
        map.put("holder", run.holder());
        map.put("epoch", run.epoch());
        map.put("versionBefore", run.versionBefore());
        return map;
    }

    private static ConnectorMaintenanceRun runFromMap(Map<String, Object> map) {
        return new ConnectorMaintenanceRun(
                UUID.fromString(asString(map.get("tableId"))),
                UUID.fromString(asString(map.get("runId"))),
                asString(map.get("holder")),
                asLong(map.get("epoch")),
                asString(map.get("versionBefore")));
    }

    private static Map<String, Object> tableIdentityToMap(TableIdentity identity) {
        var map = new LinkedHashMap<String, Object>();
        map.put("format", identity.format());
        map.put("formatTableUuid", identity.formatTableUuid());
        map.put("location", identity.location());
        map.put("schemaFingerprint", identity.schemaFingerprint());
        return map;
    }

    private static TableIdentity tableIdentityFromMap(Map<String, Object> map) {
        return new TableIdentity(asString(map.get("format")), asString(map.get("formatTableUuid")),
                asString(map.get("location")), asString(map.get("schemaFingerprint")));
    }

    private static Map<String, Object> versionTokenToMap(TableVersionToken token) {
        var map = new LinkedHashMap<String, Object>();
        map.put("format", token.format());
        map.put("token", token.token());
        return map;
    }

    private static TableVersionToken versionTokenFromMap(Map<String, Object> map) {
        return new TableVersionToken(asString(map.get("format")), asString(map.get("token")));
    }

    private static Map<String, Object> budgetToMap(CompactionPlan.Budget budget) {
        var map = new LinkedHashMap<String, Object>();
        map.put("maxGroupsPerPage", budget.maxGroupsPerPage());
        map.put("maxReferenceBytesPerPage", budget.maxReferenceBytesPerPage());
        map.put("maxInputFilesPerGroup", budget.maxInputFilesPerGroup());
        map.put("maxInputBytesPerGroup", budget.maxInputBytesPerGroup());
        map.put("maxWorkingSetBytesPerGroup", budget.maxWorkingSetBytesPerGroup());
        map.put("maxOutputFilesPerGroup", budget.maxOutputFilesPerGroup());
        map.put("maxOutputBytesPerGroup", budget.maxOutputBytesPerGroup());
        return map;
    }

    private static CompactionPlan.Budget budgetFromMap(Map<String, Object> map) {
        return new CompactionPlan.Budget(
                asInt(map.get("maxGroupsPerPage")),
                asInt(map.get("maxReferenceBytesPerPage")),
                asInt(map.get("maxInputFilesPerGroup")),
                asLong(map.get("maxInputBytesPerGroup")),
                asLong(map.get("maxWorkingSetBytesPerGroup")),
                asInt(map.get("maxOutputFilesPerGroup")),
                asLong(map.get("maxOutputBytesPerGroup")));
    }

    private static Map<String, Object> groupToMap(CompactionPlan.Group group) {
        var map = new LinkedHashMap<String, Object>();
        map.put("ordinal", group.ordinal());
        map.put("scope", scopeToMap(group.scope()));
        map.put("inputInventorySha256", group.inputInventorySha256());
        map.put("inputReference", group.inputReference());
        map.put("inputFiles", group.inputFiles());
        map.put("inputBytes", group.inputBytes());
        map.put("workingSetBytes", group.workingSetBytes());
        return map;
    }

    private static CompactionPlan.Group groupFromMap(Map<String, Object> map) {
        return new CompactionPlan.Group(
                asLong(map.get("ordinal")),
                scopeFromMap(asMap(map.get("scope"))),
                asString(map.get("inputInventorySha256")),
                asString(map.get("inputReference")),
                asInt(map.get("inputFiles")),
                asLong(map.get("inputBytes")),
                asLong(map.get("workingSetBytes")));
    }

    private static Map<String, Object> scopeToMap(CompactionPlan.Scope scope) {
        var map = new LinkedHashMap<String, Object>();
        map.put("layoutFingerprint", scope.layoutFingerprint());
        map.put("partitionFingerprint", scope.partitionFingerprint());
        map.put("bucket", scope.bucket().isPresent() ? scope.bucket().getAsInt() : null);
        return map;
    }

    private static CompactionPlan.Scope scopeFromMap(Map<String, Object> map) {
        var bucketObj = map.get("bucket");
        var bucket = bucketObj == null ? OptionalInt.empty() : OptionalInt.of(asInt(bucketObj));
        return new CompactionPlan.Scope(asString(map.get("layoutFingerprint")),
                asString(map.get("partitionFingerprint")), bucket);
    }

    /** Reconstructs an attempt from a persisted attempt ID and its owning page's group. */
    public static CompactionStage.Attempt reconstructAttempt(CompactionPlan plan,
                                                             CompactionPlan.Group group,
                                                             UUID attemptId) {
        return new CompactionStage.Attempt(plan, group, attemptId);
    }

    /** Reconstructs a receipt from persisted output data and its attempt identity. */
    public static CompactionStage.Receipt reconstructReceipt(CompactionStage.Attempt attempt,
            String outputInventorySha256, String receiptReference, int outputFiles, long outputBytes) {
        return new CompactionStage.Receipt(attempt.identity(), outputInventorySha256, receiptReference,
                outputFiles, outputBytes);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object value) {
        if (!(value instanceof Map)) throw new IllegalStateException("Expected JSON object");
        return (Map<String, Object>) value;
    }

    @SuppressWarnings("unchecked")
    private static List<Object> asList(Object value) {
        if (!(value instanceof List)) throw new IllegalStateException("Expected JSON array");
        return (List<Object>) value;
    }

    private static String asString(Object value) {
        if (!(value instanceof String s)) throw new IllegalStateException("Expected JSON string");
        return s;
    }

    private static int asInt(Object value) {
        if (value instanceof Number n) return n.intValue();
        throw new IllegalStateException("Expected JSON number");
    }

    private static long asLong(Object value) {
        if (value instanceof Number n) return n.longValue();
        throw new IllegalStateException("Expected JSON number");
    }
}
