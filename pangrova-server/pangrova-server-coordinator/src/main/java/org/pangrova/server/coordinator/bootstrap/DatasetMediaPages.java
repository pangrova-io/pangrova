package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration.AuthorityCheck;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration.Header;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration.Page;
import org.pangrova.ai.control.feature.DatasetMediaPagedProof;
import org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration;
import org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration.ProofPage;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.governance.api.quality.FrozenMediaValidatorReport;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;

/** Immutable page inputs and retained proofs share the version's publication compare-and-set. */
@JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
final class DatasetMediaPages {
    List<Page> declarations = new ArrayList<>();
    List<DatasetExternalMediaManifest> proofs = new ArrayList<>();
    List<Map<String, String>> slices = new ArrayList<>();
    TreeSet<Long> coveredBuckets = new TreeSet<>();
    AuthorityCheck authority;
    int scanned;
    String root;

    private static void require(boolean condition) {
        if (!condition) throw new IllegalStateException("Original media page or publication evidence changed");
    }

    void append(Page page) {
        if (page.ordinal() < declarations.size()) {
            require(page.equals(declarations.get(page.ordinal())));
            return;
        }
        if (page.ordinal() != declarations.size()) {
            throw new IllegalArgumentException("Dataset media pages must be globally ordered");
        }
        if (!declarations.isEmpty()) {
            var previous = declarations.get(page.ordinal() - 1).declaration().members();
            var last = previous.get(previous.size() - 1).memberId();
            if (Utf8Order.compareUnsigned(last, page.declaration().members().get(0).memberId()) >= 0) {
                throw new IllegalArgumentException("Dataset media members must be globally ordered");
            }
        }
        declarations.add(page);
    }

    AuthorityCheck begin(long revision, String subject) {
        if (authority == null || revision != authority.revision() || !authority.subjectSha256().equals(subject)) {
            long generation = authority == null ? 1 : Math.incrementExact(authority.generation());
            authority = new AuthorityCheck(revision, subject, generation, 0, proofs.size());
        }
        return authority;
    }

    void current(AuthorityCheck expected, long revision) {
        require(Objects.requireNonNull(expected).equals(authority) && authority.revision() == revision);
    }

    void prove(int ordinal, DatasetExternalMediaManifest proof) {
        require(ordinal >= 0 && ordinal <= proofs.size() && ordinal < declarations.size());
        declarations.get(ordinal).declaration().require(proof);
        if (ordinal < proofs.size()) {
            require(proof.equals(proofs.get(ordinal)));
            return;
        }
        proofs.add(proof);
    }

    AuthorityCheck checked(int ordinal) {
        require(ordinal == authority.checkedPages() && ordinal < proofs.size());
        authority = new AuthorityCheck(authority.revision(), authority.subjectSha256(),
                authority.generation(), ordinal + 1, proofs.size());
        return authority;
    }

    ProofPage qualityPage(int ordinal, DatasetPagedMediaQualityDeclaration.Header policy) {
        require(ordinal >= 0 && ordinal < authority.checkedPages());
        var page = declarations.get(ordinal);
        var proof = proofs.get(ordinal);
        return new ProofPage(page, proof, proof.sha256(), page.quality().require(policy, page));
    }

    void recordSlices(ProofPage page, Map<String, String> verified) {
        int ordinal = page.declaration().ordinal();
        DatasetPagedMediaQualityDeclaration.slicePageSha256(page, verified);
        for (var entry : page.declaration().quality().assignments()) {
            var observation = entry.validatorObservation();
            if (observation != null) require(observation.sliceSha256().equals(verified.get(entry.memberId())));
        }
        require(ordinal <= slices.size());
        if (ordinal == slices.size()) slices.add(Map.copyOf(verified));
        else require(slices.get(ordinal).equals(verified));
    }

    boolean scan(DatasetPagedMediaQualityDeclaration.Header policy) {
        require(slices.size() == policy.pages());
        int stop = Math.min(scanned + 128, policy.memberCount());
        var plan = policy.validatorPlan();
        while (scanned < stop) {
            int page = scanned / DatasetExternalMediaManifest.MAX_PAGE_MEMBERS;
            int offset = scanned % DatasetExternalMediaManifest.MAX_PAGE_MEMBERS;
            var value = declarations.get(page).quality().assignments().get(offset);
            if (plan != null && plan.thresholds().timeCoverage() != null) {
                coveredBuckets.add(plan.thresholds().timeCoverage().bucket(value.validatorObservation().eventTime()));
            }
            scanned++;
        }
        return scanned == policy.memberCount();
    }

    String seal(Header header) {
        if (proofs.size() != header.pageCount() || authority.checkedPages() != proofs.size()) {
            throw new IllegalStateException("Dataset media proof tree is incomplete");
        }
        var layer = new ArrayList<String>();
        for (int i = 0; i < proofs.size(); i++) layer.add(DatasetMediaPagedProof.leaf(i, proofs.get(i).sha256()));
        for (int depth = 0; layer.size() > 1; depth++) {
            if ((layer.size() & 1) == 1) layer.add(DatasetMediaPagedProof.empty(depth));
            var next = new ArrayList<String>();
            for (int i = 0; i < layer.size(); i += 2) next.add(DatasetMediaPagedProof.combine(layer.get(i), layer.get(i + 1)));
            layer = next;
        }
        var first = proofs.get(0);
        String digest = DatasetMediaPagedProof.root(first.definitionSha256(), first.retainThrough(),
                header.memberCount(), layer.get(0));
        require(root == null || root.equals(digest));
        root = digest;
        return digest;
    }

    DatasetExternalMediaQualityDecision quality(DatasetPagedMediaQualityDeclaration.Header policy) {
        require(scanned == policy.memberCount() && slices.size() == policy.pages());
        var counts = new HashMap<String, Integer>();
        var assignments = new HashMap<String, String>();
        var observations = new ArrayList<FrozenMediaValidatorReport.Observation>();
        String chain = null;
        for (int i = 0; i < slices.size(); i++) {
            var page = qualityPage(i, policy);
            var verified = slices.get(i);
            var digest = DatasetPagedMediaQualityDeclaration.slicePageSha256(page, verified);
            chain = DatasetPagedMediaQualityDeclaration.sliceChainSha256(chain, digest);
            for (var value : page.declaration().quality().assignments()) {
                var split = value.split();
                counts.merge(split, 1, Math::addExact);
                sameSplit(assignments, "group:" + value.groupId(), split);
                sameSplit(assignments, "slice:" + verified.get(value.memberId()), split);
                for (var cohort : value.cohorts()) sameSplit(assignments, "cohort:" + cohort.id(), split);
                if (value.validatorObservation() != null) observations.add(value.validatorObservation());
            }
        }
        policy.minimumCounts().forEach((split, n) -> require(counts.getOrDefault(split, 0) >= n));
        var plan = policy.validatorPlan();
        if (plan != null) {
            var hash = FrozenMediaValidatorReport.fingerprint(plan.producerIdentitySha256(),
                    plan.validatorArtifactSha256(), plan.thresholds(), observations);
            var report = new FrozenMediaValidatorReport(plan.producerIdentitySha256(), plan.validatorArtifactSha256(),
                    hash, plan.thresholds(), observations);
            var failures = report.violations();
            if (failures.contains(FrozenMediaValidatorReport.Violation.TIME_COVERAGE)) {
                throw new IllegalStateException("Insufficient aggregate UTC time coverage");
            }
            require(failures.isEmpty());
        }
        return new DatasetExternalMediaQualityDecision(DatasetExternalMediaQualityDecision.EXACT_MEDIA_V2,
                proofs.get(0).definitionSha256(), root, DatasetPagedMediaQualityDeclaration.policySha256(policy),
                policy.allowedUses(), counts, policy.similarityEvidence(), chain);
    }

    private static void sameSplit(Map<String, String> assignments, String key, String split) {
        String previous = assignments.putIfAbsent(key, split);
        require(previous == null || previous.equals(split));
    }

    DatasetExternalMediaManifest.Page published(int ordinal) {
        var proof = proofs.get(ordinal);
        int members = proofs.stream().mapToInt(page -> page.members().size()).sum();
        return new DatasetExternalMediaManifest.Page(root, proof.definitionSha256(), proof.retainThrough(), members,
                ordinal, proof.members(), DatasetMediaPagedProof.FORMAT);
    }
}
