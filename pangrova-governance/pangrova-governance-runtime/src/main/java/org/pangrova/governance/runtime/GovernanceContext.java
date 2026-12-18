package org.pangrova.governance.runtime;

import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.governance.runtime.classification.ColumnTagService;
import org.pangrova.governance.runtime.classification.TagBasedSecurityPolicy;
import org.pangrova.governance.runtime.lineage.LineageEventEmitter;
import org.pangrova.governance.runtime.quality.GovernanceStatementHandler;
import org.pangrova.governance.runtime.quality.CronScheduler;
import org.pangrova.governance.api.quality.QualityRuleStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point wiring for the governance module.
 * Connects lineage, quality, and classification components.
 */
public class GovernanceContext implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(GovernanceContext.class);

    private final LineageEventEmitter lineageEmitter;
    private final GovernanceStatementHandler statementHandler;
    private final TagBasedSecurityPolicy securityPolicy;
    private final ColumnTagService columnTagService;
    private final CronScheduler cronScheduler;
    private final QualityRuleStore ruleStore;

    /** Primary constructor accepting a dependencies parameter object. */
    public GovernanceContext(GovernanceDeps deps) {
        this.lineageEmitter = deps.lineageEmitter();
        this.statementHandler = deps.statementHandler();
        this.securityPolicy = deps.securityPolicy();
        this.cronScheduler = deps.cronScheduler();
        this.ruleStore = deps.ruleStore();
        this.columnTagService = java.util.Objects.requireNonNull(deps.columnTagService(), "columnTagService");
    }

    /**
     * Loads all enabled quality rules from the store and schedules them.
     * Registers TagBasedSecurityPolicy as a listener on ColumnTagService
     * so masking rules activate on tag changes.
     * Called during bootstrap to activate governance capabilities.
     */
    public void initialize() {
        initialize(true);
    }

    /** Query coordinators may own durable scheduling separately from lineage and classification. */
    public void initialize(boolean scheduleQualityRules) {
        if (securityPolicy != null) {
            columnTagService.addListener(securityPolicy);
            LOG.info("action=tag_listener_registered listener=TagBasedSecurityPolicy");
        }
        if (scheduleQualityRules) {
            schedulePersistedRules();
        } else {
            LOG.info("action=governance_initialized rulesScheduled=0");
        }
    }

    /** Schedules persisted rules after the query-owned quality executor is installed. */
    public int schedulePersistedRules() {
        if (cronScheduler.usesDiscovery()) return 0;
        var rules = ruleStore.getAllEnabledRules();
        rules.forEach(cronScheduler::scheduleRule);
        LOG.info("action=quality_rules_scheduled count={}", rules.size());
        return rules.size();
    }

    public LineageEventEmitter lineageEmitter() { return lineageEmitter; }
    public GovernanceStatementHandler statementHandler() { return statementHandler; }
    public TagBasedSecurityPolicy securityPolicy() { return securityPolicy; }
    public ColumnTagService columnTagService() { return columnTagService; }
    public CronScheduler cronScheduler() { return cronScheduler; }

    @Override
    public void close() {
        // Stop actual quality producers before joining the lineage consumer.
        ResourceCloser.closeAll(null, () -> {
            if (securityPolicy != null) columnTagService.removeListener(securityPolicy);
        }, cronScheduler::close, this::closeLineage);
    }

    private void closeLineage() {
        lineageEmitter.close();
        if (lineageEmitter.shutdownTimedOut()) {
            throw new IllegalStateException("Governance lineage owner has not actually terminated");
        }
    }
}
