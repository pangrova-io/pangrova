/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.coordinator.query.execution.dispatch.task.semanticview;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.parser.api.ast.statement.ShowSemanticViewsStatement;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.semantic.api.version.SemanticViewOperations;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.TypedRow;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/** Lists governed Semantic View versions visible in an authorized tenant schema. */
public final class ShowSemanticViewsTask implements MetadataTask<ShowSemanticViewsStatement> {

    private static final List<String> COLUMNS = List.of(
            "catalog_name", "schema_name", "view_name", "version", "active",
            "active_version", "publication_epoch", "validation_state", "owner", "created_at");

    private static final Map<String, PangrovaType> COLUMN_TYPES =
            Map.of("version", PangrovaType.BIGINT, "active", PangrovaType.BOOLEAN,
                    "active_version", PangrovaType.BIGINT, "publication_epoch", PangrovaType.BIGINT);

    private final Function<StatementExecutionContext, SemanticViewOperations> serviceForStatement;

    public ShowSemanticViewsTask(Function<StatementExecutionContext, SemanticViewOperations> serviceForStatement) {
        this.serviceForStatement = Objects.requireNonNull(serviceForStatement, "serviceForStatement");
    }

    @Override
    public StatementResult execute(
            ShowSemanticViewsStatement statement,
            StatementExecutionContext context) {
        var scope = SemanticViewSqlScope.from(context).resolveSchema(statement.scope());
        var service = serviceForStatement.apply(context);
        List<TypedRow> rows = service.show(scope.user(), scope.tenantId(), scope.catalog(), scope.schema()).stream()
                .map(status -> TypedRow.builder()
                        .putString("catalog_name", status.id().catalogName())
                        .putString("schema_name", status.id().schemaName())
                        .putString("view_name", status.id().viewName())
                        .putLong("version", status.version())
                        .putRaw("active", status.active())
                        .putRaw("active_version", status.activeVersion().isPresent()
                                ? status.activeVersion().getAsLong() : null)
                        .putLong("publication_epoch", status.publicationEpoch())
                        .putString("validation_state", status.validationState().name())
                        .putString("owner", status.ownerPrincipal())
                        .putString("created_at", status.createdAt().toString())
                        .build())
                .toList();
        return new StatementResult(rows, COLUMNS, null, StatementCategory.SHOW, COLUMN_TYPES);
    }
}
