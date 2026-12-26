package org.pangrova.coordinator.feature;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.generation.source.GeneratedValueSourceEvidence;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.generation.execution.template.GenerationStageTemplateCodec;
import org.pangrova.generation.publication.enums.GenerationSourceCoverage;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildMetadataStore;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.protocol.generation.GeneratedInputWitnessArtifacts;
import org.pangrova.protocol.source.RowLocatorContractValidator;
import org.pangrova.protocol.substrait.GeneratedInputWitnessReadContract;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.GeneratedColumnDefinition;
import org.pangrova.protocol.v2.NamedValue;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

/** Reuses the original generated-value owner; this does not prove a Stage object was a model input. */
final class DatasetNativeGeneratedValueAuthority {
    private final GenerationJobStore jobs;
    private final GeneratedValueBuildMetadataStore metadata;
    private final SnapshotGenerationSplitPlanner splits;

    DatasetNativeGeneratedValueAuthority(GenerationJobStore jobs, GeneratedValueBuildMetadataStore metadata,
            SnapshotGenerationSplitPlanner splits) {
        this.jobs = Objects.requireNonNull(jobs);
        this.metadata = Objects.requireNonNull(metadata);
        this.splits = Objects.requireNonNull(splits);
    }

    void require(String tenant, DatasetExternalMediaDerivation recipe,
            TrainingDatasetDefinitionValidator.Definition definition, AuthorizedRelation relation,
            TrainingDatasetSourceRetention.SourceContext context, ConnectorReadSelection selected) {
        prepare(tenant, recipe, definition, relation, context, selected);
        // The new read must remain closed until the original signed Worker and the actual returned Stage
        // roster are integrated into this authority's fresh publication and reopen checks.
        throw invalid("Native generated derivation requires trusted original Worker input witness readback");
    }

    PreparedWitness prepare(String tenant, DatasetExternalMediaDerivation recipe,
            TrainingDatasetDefinitionValidator.Definition definition, AuthorizedRelation relation,
            TrainingDatasetSourceRetention.SourceContext context, ConnectorReadSelection selected) {
        var receipt = Objects.requireNonNull(recipe.nativeGeneratedValue());
        var table = definition.primary().name();
        if (definition.sources().size() != 1 || !receipt.sourceId().equals(table.toString())
                || !receipt.sourceSnapshot().equals(definition.primary().snapshot())) {
            throw invalid("Native generated receipt differs from its Dataset primary source");
        }
        // Reuse the exact unmasked and unfiltered direct-field projection proof.
        DatasetBlobSourceAdmission.requireRawProjection(relation, table, receipt.targetColumn());

        var actual = selected.declaration().requireExactDeclaration();
        var definitions = GeneratedColumnMetadataCodec.decode(actual.properties());
        var declaration = WriteDeclarationSnapshot.capture(table, actual, definitions.toByteArray(),
                definitions.getDefinitionsCount() != 0);
        var selectedDefinition = definitions.getDefinitionsList().stream()
                .filter(column -> column.getTargetColumn().equals(receipt.targetColumn()))
                .findFirst().orElseThrow(() ->
                        invalid("Native generated receipt is not the selected generated target"));
        int ordinal = relation.outputNames().indexOf(receipt.targetColumn());
        if (ordinal < 0 || !selectedDefinition.getOutputType().getCanonicalSql()
                .equals(relation.outputTypeNames().get(ordinal))) {
            throw invalid("Native generated receipt differs from its compiled VECTOR target");
        }
        var reference = metadata.findGenerationForDeclaration(tenant, receipt.sourceId(), receipt.targetColumn(),
                receipt.sourceSnapshot(), new GeneratedValueBuildMetadataStore.Declaration(table.catalog(),
                        table.schema(), table.table(), declaration.schemaSha256(),
                        declaration.generatedColumnsSha256()))
                .orElseThrow(() -> invalid("No original published generated target for this declaration"));
        if (!reference.tenantId().equals(tenant) || !reference.artifactId().equals(receipt.artifactId())
                || !reference.generation().equals(receipt.generation())
                || !reference.sourceId().equals(receipt.sourceId())
                || !reference.sourceSnapshot().equals(receipt.sourceSnapshot())
                || !reference.targetColumn().equals(receipt.targetColumn())) {
            throw invalid("Native generated receipt differs from its original selected generation");
        }
        var verified = load(jobs, tenant, receipt);
        var pin = verified.pin().reservation();
        var owner = selected.physicalOwner().orElseThrow(() ->
                invalid("Selected generated source lacks its physical owner"));
        var dependency = GenerationDependencySet.nativeSourceSnapshot(receipt.sourceId(), receipt.sourceSnapshot(),
                new GenerationDependencySet.NativeSourceIdentity(selected.sourceIdentity(), owner.identity()));
        requireSourceOwner(receipt, context, verified, pin, dependency);
        var connector = context.connector();
        var sourceMetadata = context.deployment().queryCatalog(connector).metadata();
        GeneratedValueSourceEvidence.validate(table, connector, sourceMetadata, pin, context.deployment());
        var sourceSplits = splits.enumerateSelected(table, receipt.sourceSnapshot(), connector, selected,
                context.deployment()).stream().map(split -> decode(split.canonicalSplitBytes())).toList();
        var detail = requirePublishedBinding(tenant, recipe, declaration, selectedDefinition, receipt, verified,
                dependency, sourceSplits);
        var hold = new GeneratedInputWitnessDispatchOwner.SourceHold() {
            @Override
            public void retain(String childExecutionId) {
                requireCurrent();
                jobs.retainGeneratedValueSnapshotPinForExecution(tenant, verified.manifest().jobId(),
                        receipt.artifactId(), receipt.generation(), receipt.sourceId(), receipt.sourceSnapshot(),
                        pin.source().catalogDeploymentSha256(), pin.source().proof(), childExecutionId);
                requireCurrent();
            }

            @Override
            public void requireCurrent() {
                var current = load(jobs, tenant, receipt);
                if (!verified.manifest().equals(current.manifest()) || !verified.dispatch().equals(current.dispatch())
                        || !pin.sameOrigin(current.pin().reservation())) {
                    throw invalid("Original generated witness publication or source owner changed");
                }
                GeneratedValueSourceEvidence.validate(table, connector, sourceMetadata, pin, context.deployment());
            }
        };
        return new PreparedWitness(detail, hold);
    }

    private static void requireSourceOwner(DatasetExternalMediaDerivation.NativeGeneratedValue receipt,
            TrainingDatasetSourceRetention.SourceContext context, Verified verified,
            GeneratedValueSnapshotPin.Reservation pin, GenerationDependencySet dependency) {
        if (!dependency.equals(verified.manifest().dependencySet())
                || !dependency.nativeSourceIdentity(receipt.sourceId(), receipt.sourceSnapshot()).orElseThrow()
                        .equals(pin.source().proof())
                || !context.deployment().fingerprint().equals(pin.source().catalogDeploymentSha256())) {
            throw invalid("Native generated receipt differs from its original physical source owner");
        }
    }

    private org.pangrova.protocol.v2.GeneratedInputWitnessReadDetail requirePublishedBinding(
            String tenant, DatasetExternalMediaDerivation recipe,
            WriteDeclarationSnapshot declaration, GeneratedColumnDefinition selectedDefinition,
            DatasetExternalMediaDerivation.NativeGeneratedValue receipt, Verified verified,
            GenerationDependencySet dependency, java.util.List<DataSplit> sourceSplits) {
        // The existing publication owner validates concrete complete split coverage,
        // output format, immutable manifest, dependencies and original write template.
        if (verified.manifest().rowCount() > GeneratedInputWitnessArtifacts.MAX_ROWS
                || verified.manifest().totalBytes() > GeneratedInputWitnessArtifacts.MAX_READ_BYTES
                || sourceSplits.size() > GeneratedInputWitnessArtifacts.MAX_ROWS) {
            throw invalid("Native generated input proof exceeds its original cohort budget");
        }
        var resolver = new PublishedGenerationBindingResolver(jobs);
        var result = resolver.resolveTemplate(
                new PublishedGenerationBindingResolver.GenerationResolutionIntent(tenant, receipt.artifactId(),
                        GenerationOutputTypeIds.GENERATED_COLUMN_VALUES, receipt.generation(), receipt.sourceId(),
                        receipt.sourceSnapshot(), GenerationSourceCoverage.COMPLETE_GENERATION,
                        Optional.of(dependency)),
                sourceSplits).orElseThrow(() ->
                        invalid("Native generated receipt lacks its original complete row coverage"));
        if (result.definitionSnapshot().filter(actualDefinition -> actualDefinition.declaration().equals(declaration))
                .isEmpty()) {
            throw invalid("Native generated receipt differs from its original protected declaration");
        }
        requireArtifact(receipt, selectedDefinition, result.binding());
        requireModel(receipt, recipe.modelSha256(), selectedDefinition, verified.dispatch());
        // Reuse the exact original publication materializer. This binds every
        // physical source and companion object before requesting any Worker.
        var template = org.pangrova.protocol.v2.OperatorBinding.newBuilder()
                .setPlanNodeId("generated-input-proof")
                .addArtifacts(result.binding()).build();
        var bound = resolver.materializeForTasks(tenant, java.util.List.of(template),
                java.util.List.of(sourceSplits)).get(0).get(0).getArtifacts(0);
        var detail = GeneratedInputWitnessReadContract.detail(
                "generated-input-proof", bound);
        if (detail.getRowCount() != verified.manifest().rowCount()
                || detail.getObjectReadBytes() != verified.manifest().totalBytes()) {
            throw invalid("Native generated input proof differs from the original published extent");
        }
        return detail;
    }

    record PreparedWitness(org.pangrova.protocol.v2.GeneratedInputWitnessReadDetail detail,
            GeneratedInputWitnessDispatchOwner.SourceHold source) {}

    record Verified(GenerationManifest manifest, GenerationDispatchSpec dispatch, GeneratedValueSnapshotPin pin) {}

    static Verified load(GenerationJobStore jobs, String tenant,
            DatasetExternalMediaDerivation.NativeGeneratedValue receipt) {
        var manifest = jobs.findPublishedGeneration(tenant, receipt.artifactId(), receipt.generation(),
                receipt.sourceSnapshot()).orElseThrow(() -> invalid("Native generated receipt is not published"));
        if (!manifest.tenantId().equals(tenant) || !manifest.artifactId().equals(receipt.artifactId())
                || !manifest.generation().equals(receipt.generation())
                || !manifest.sourceId().equals(receipt.sourceId())
                || !manifest.sourceSnapshot().equals(receipt.sourceSnapshot())
                || !GenerationOutputTypeIds.GENERATED_COLUMN_VALUES.equals(manifest.artifactType())
                || !Sha256Digests.equalSha256(manifest.manifestSha256(), receipt.manifestSha256())
                || manifest.rowCount() <= 0 || manifest.totalBytes() <= 0) {
            throw invalid("Native generated receipt differs from the immutable published manifest");
        }
        // These methods reauthorize the original subject/policies before returning
        // any evidence; a missing or revoked original owner is not substitutable.
        var dispatch = jobs.loadAuthorizedDispatchSpec(tenant, manifest.jobId());
        var pin = jobs.loadAuthorizedGeneratedValueSnapshotPin(tenant, manifest.jobId())
                .orElseThrow(() -> invalid("Missing original generated value retention owner"));
        requirePin(tenant, receipt, manifest, dispatch, pin);
        return new Verified(manifest, dispatch, pin);
    }

    private static void requirePin(String tenant, DatasetExternalMediaDerivation.NativeGeneratedValue receipt,
            GenerationManifest manifest, GenerationDispatchSpec dispatch, GeneratedValueSnapshotPin pin) {
        var original = pin.reservation();
        if (!dispatch.tenantId().equals(tenant) || !dispatch.jobId().equals(manifest.jobId())
                || pin.state() != SnapshotPinState.PINNED || !manifest.jobId().equals(pin.jobId())
                || !original.tenantId().equals(tenant) || !original.artifactId().equals(receipt.artifactId())
                || !original.generation().equals(receipt.generation())
                || !original.sourceId().equals(receipt.sourceId())
                || !original.sourceSnapshot().equals(receipt.sourceSnapshot())
                || !original.authority().hasSamePrincipalAndScope(dispatch)) {
            throw invalid("Native generated receipt differs from the original authorized pin or dispatch");
        }
    }

    static void requireArtifact(DatasetExternalMediaDerivation.NativeGeneratedValue receipt,
            GeneratedColumnDefinition selected, ArtifactBinding binding) {
        var properties = binding.getPropertiesList().stream().collect(Collectors.toMap(NamedValue::getName,
                NamedValue::getValue));
        int dimension = VectorLogicalType.requireDimension(selected.getOutputType());
        if (!binding.getArtifactId().equals(receipt.artifactId())
                || !binding.getGeneration().equals(receipt.generation())
                || !Sha256Digests.equalSha256(binding.getReadEpoch(), receipt.manifestSha256())
                || !binding.getSourceId().equals(receipt.sourceId())
                || !binding.getSourceSnapshot().equals(receipt.sourceSnapshot())
                || !selected.getTargetColumn().equals(receipt.targetColumn())
                || !receipt.targetColumn().equals(string(properties, "target_column"))
                || !selected.getOutputType().getCanonicalSql().equals(string(properties, "output_type"))
                || properties.getOrDefault("vector_dimension", org.pangrova.protocol.v2.TypedValue
                        .getDefaultInstance()).getInt64Value() != dimension
                || !string(properties, "source_encoding").equals(
                        org.pangrova.planner.constants.GeneratedColumnSourceEncoding.NAME)
                || !string(properties, "execution_mode").equals(selected.getExecutionMode().name())
                || !binding.hasRowLocator()) {
            throw invalid("Native generated receipt differs from original VECTOR and row-locator contract");
        }
        requireOrderedInputs(selected, properties);
        RowLocatorContractValidator.validate(binding.getRowLocator());
    }

    private static void requireOrderedInputs(GeneratedColumnDefinition selected,
            Map<String, org.pangrova.protocol.v2.TypedValue> properties) {
        var sourceColumns = properties.keySet().stream().filter(key -> key.startsWith("source_column.")).count();
        if (sourceColumns != selected.getSourceColumnsCount()) {
            throw invalid("Native generated receipt differs from original ordered input columns");
        }
        for (int index = 0; index < selected.getSourceColumnsCount(); index++) {
            if (!selected.getSourceColumns(index).equals(string(properties, "source_column." + index))) {
                throw invalid("Native generated receipt differs from original ordered input columns");
            }
        }
    }

    private static String string(Map<String, org.pangrova.protocol.v2.TypedValue> properties, String name) {
        return properties.getOrDefault(name, org.pangrova.protocol.v2.TypedValue.getDefaultInstance()).getStringValue();
    }

    static void requireModel(DatasetExternalMediaDerivation.NativeGeneratedValue receipt, String modelSha256,
            GeneratedColumnDefinition selected, GenerationDispatchSpec dispatch) {
        if (selected.getExecutionMode() != org.pangrova.protocol.v2.ExecutionMode.EXECUTION_MODE_ASYNC
                || !org.pangrova.protocol.capability.CapabilityIdentities.matches(selected.getCapability(),
                        org.pangrova.protocol.capability.BuiltInCapabilityCatalog.aiEmbeddingPlanRef())) {
            throw invalid("Native generated receipt requires the original ASYNC embedding declaration");
        }
        var graph = dispatch.stageGraph();
        var snapshots = graph.modelSnapshots();
        var matching = snapshots.stream().filter(model ->
                model.logicalName().equals(selected.getLogicalModelName())).toList();
        if (matching.size() != 1) throw invalid("Native generated receipt requires its single original model");
        var model = matching.get(0);
        String deployment = model.deploymentVersion();
        String digestPrefix = "sha256:";
        String deploymentDigest = deployment.startsWith(digestPrefix)
                ? deployment.substring(digestPrefix.length()) : deployment;
        if (!Sha256Digests.equalSha256(model.signature(), receipt.modelSignatureSha256())
                || !Sha256Digests.equalSha256(deploymentDigest, modelSha256)) {
            throw invalid("Native generated receipt differs from original model artifact or signature");
        }
        var stages = graph.stages().stream()
                .filter(stage -> stage.pageKind() == GenerationPageKind.SOURCE_MAP).toList();
        if (stages.size() != 1) throw invalid("Native generated receipt lacks its original source-map stage");
        var bindings = GenerationStageTemplateCodec.read(stages.get(0), snapshots).operatorBindings().stream()
                .filter(org.pangrova.protocol.v2.OperatorBinding::hasModel).toList();
        if (bindings.size() != 1
                || !bindings.get(0).getModel().getModel().getId().equals(selected.getLogicalModelName())
                || !org.pangrova.protocol.capability.CapabilityIdentities.matches(bindings.get(0).getCapability(),
                        selected.getCapability())
                || !bindings.get(0).getModel().getOutputType().equals(selected.getOutputType())) {
            throw invalid("Native generated receipt differs from the frozen model result contract");
        }
    }

    private static DataSplit decode(byte[] bytes) {
        try {
            return DataSplit.parseFrom(bytes);
        } catch (InvalidProtocolBufferException malformed) {
            throw invalid("Native generated receipt has malformed retained source split");
        }
    }

    private static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException(message);
    }
}
