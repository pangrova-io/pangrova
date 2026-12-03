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
package org.pangrova.parser.syntax;

import org.junit.jupiter.api.Test;
import org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement;
import org.pangrova.parser.api.enums.StatementType;
import org.pangrova.parser.api.exception.ParseException;
import org.pangrova.parser.format.AstPrinter;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingDatasetParserTest {
    private final AntlrSqlParser parser = new AntlrSqlParser();

    @Test
    void explicitVersionLifecycleRoundTripsWithEscapedDefinition() {
        List<String> statements = List.of(
                "CREATE TRAINING DATASET IF NOT EXISTS lake.ml.dataset VERSION 1 "
                        + "AS '{\"source_query\":\"SELECT ''a'' AS label FROM orders\"}'",
                "ALTER TRAINING DATASET lake.ml.dataset PUBLISH VERSION 1",
                "DESCRIBE TRAINING DATASET lake.ml.dataset VERSION 1",
                "ALTER TRAINING DATASET lake.ml.dataset RETIRE VERSION 1");
        assertThat(statements.stream().map(parser::parse).map(s -> s.type()).toList())
                .containsExactly(StatementType.CREATE_TRAINING_DATASET, StatementType.PUBLISH_TRAINING_DATASET,
                        StatementType.DESCRIBE_TRAINING_DATASET, StatementType.RETIRE_TRAINING_DATASET);
        var created = (CreateTrainingDatasetStatement) parser.parse(statements.get(0));
        assertThat(created.datasetName().parts()).containsExactly("lake", "ml", "dataset");
        assertThat(created.ifNotExists()).isTrue();
        assertThat(created.definitionJson()).contains("SELECT 'a'");
        AstPrinter printer = new AstPrinter();
        statements.forEach(sql -> {
            var statement = parser.parse(sql);
            assertThat(parser.parse(printer.print(statement))).isEqualTo(statement);
        });
    }

    @Test
    void rejectsMissingZeroAndOverflowVersionsAndLeavesKeywordsUsableAsIdentifiers() {
        for (String sql : List.of(
                "CREATE TRAINING DATASET d VERSION 0 AS '{}'",
                "ALTER TRAINING DATASET d PUBLISH VERSION 9223372036854775808",
                "DESCRIBE TRAINING DATASET d", "ALTER TRAINING DATASET d RETIRE VERSION 0")) {
            assertThatThrownBy(() -> parser.parse(sql)).isInstanceOf(ParseException.class);
        }
        assertThat(parser.parse("SELECT training, dataset, retire FROM t").type())
                .isEqualTo(StatementType.QUERY);
    }
}
