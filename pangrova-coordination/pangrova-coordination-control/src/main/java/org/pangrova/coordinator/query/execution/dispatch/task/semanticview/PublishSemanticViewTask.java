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
import org.pangrova.parser.api.ast.statement.PublishSemanticViewStatement;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.semantic.api.version.SemanticViewOperations;
import org.pangrova.types.value.TypedRow;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/** Executes metadata-only ALTER SEMANTIC VIEW ... PUBLISH VERSION. */
public final class PublishSemanticViewTask implements MetadataTask<PublishSemanticViewStatement> {

    private static final List<String> COLUMNS = List.of(
            "catalog_name", "schema_name", "view_name",
            "active_version", "publication_epoch");

    private final Function<StatementExecutionContext, SemanticViewOperations> serviceForStatement;

    public PublishSemanticViewTask(Function<StatementExecutionContext, SemanticViewOperations> serviceForStatement) {
        this.serviceForStatement = Objects.requireNonNull(serviceForStatement, "serviceForStatement");
    }

    @Override
    public StatementResult execute(
            PublishSemanticViewStatement statement,
            StatementExecutionContext context) {
        var scope = SemanticViewSqlScope.from(context);
        var view = scope.resolveView(statement.viewName());
        var service = serviceForStatement.apply(context);
        var publication = service.publish(scope.user(), view, statement.version(),
                statement.expectedPublicationEpoch());
        TypedRow row = TypedRow.builder()
                .putString("catalog_name", publication.id().catalogName())
                .putString("schema_name", publication.id().schemaName())
                .putString("view_name", publication.id().viewName())
                .putLong("active_version", publication.activeVersion())
                .putLong("publication_epoch", publication.publicationEpoch())
                .build();
        return new StatementResult(List.of(row), COLUMNS, null, StatementCategory.DDL);
    }
}
