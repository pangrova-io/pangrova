package org.pangrova.parser.build;

import org.pangrova.parser.api.enums.EmbeddingMode;
import org.pangrova.parser.api.enums.FileStorageMode;
import org.pangrova.parser.api.exception.ParseException;
import org.pangrova.parser.build.antlr.PangrovaSqlBaseVisitor;
import org.pangrova.parser.build.antlr.PangrovaSqlParser;
import org.pangrova.parser.lexical.PartitionTransformColumnTokens;
import org.pangrova.parser.api.ast.CreateCatalogStatement;
import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.parser.api.ast.ShowSchemasStatement;
import org.pangrova.parser.api.diagnostic.SourceLocation;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.AlterCatalogStatement;
import org.pangrova.parser.api.ast.statement.AlterTableStatement;
import org.pangrova.parser.api.ast.statement.AutoEmbeddingColumnSpec;
import org.pangrova.parser.api.ast.statement.CreateSchemaStatement;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.api.ast.statement.CreateViewStatement;
import org.pangrova.parser.api.ast.statement.DescribeCatalogStatement;
import org.pangrova.parser.api.ast.statement.DescribeTableStatement;
import org.pangrova.parser.api.ast.statement.DropCatalogStatement;
import org.pangrova.parser.api.ast.statement.DropTableStatement;
import org.pangrova.parser.api.ast.statement.DropViewStatement;
import org.pangrova.parser.api.ast.statement.ShowCatalogsStatement;
import org.pangrova.parser.api.ast.statement.ShowMetadataStatement;
import org.pangrova.parser.api.ast.statement.ShowTableControlsStatement;
import org.pangrova.parser.api.ast.statement.ShowTablesStatement;
import org.pangrova.parser.api.ast.statement.ShowViewsStatement;
import org.pangrova.parser.api.ast.statement.maintenance.AnalyzeStatement;
import org.pangrova.parser.api.ast.statement.maintenance.CallStatement;
import org.pangrova.parser.api.ast.statement.maintenance.CompactStatement;
import org.pangrova.parser.api.ast.statement.maintenance.OptimizeStatement;
import org.pangrova.parser.api.ast.statement.maintenance.VacuumStatement;
import org.pangrova.parser.api.enums.BaseType;
import org.pangrova.parser.api.ast.type.DataTypeSpec;
import org.pangrova.parser.api.enums.DistanceMetric;
import org.pangrova.parser.api.ast.type.FieldSpec;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/**
 * Handles DDL and DML parse-tree visitor methods, delegated from AstBuilder.
 * Covers: CREATE/DROP/ALTER TABLE, INSERT, UPDATE, DELETE, MERGE,
 * SHOW/DESCRIBE, Catalog DDL, Dynamic Table DDL, and maintenance statements.
 */
class AstDdlDmlBuilder extends PangrovaSqlBaseVisitor<Object> {

    private static final int DEFAULT_DECIMAL_PRECISION = 38;

    private final AstBuilder parent;

    AstDdlDmlBuilder(AstBuilder parent) {
        this.parent = parent;
    }

    @Override
    public CompactStatement visitCompactTable(PangrovaSqlParser.CompactTableContext ctx) {
        return new CompactStatement(parent.visitQualifiedName(ctx.qualifiedName()));
    }

    @Override
    public OptimizeStatement visitOptimizeTable(PangrovaSqlParser.OptimizeTableContext ctx) {
        return new OptimizeStatement(parent.visitQualifiedName(ctx.qualifiedName()));
    }

    @Override
    public VacuumStatement visitVacuumTable(PangrovaSqlParser.VacuumTableContext ctx) {
        return new VacuumStatement(parent.visitQualifiedName(ctx.qualifiedName()));
    }

    @Override
    public AnalyzeStatement visitAnalyzeTable(PangrovaSqlParser.AnalyzeTableContext ctx) {
        return new AnalyzeStatement(parent.visitQualifiedName(ctx.qualifiedName()));
    }

    @Override
    public CreateCatalogStatement visitCreateCatalog(PangrovaSqlParser.CreateCatalogContext ctx) {
        String name = parent.extractIdentifierText(ctx.name);
        Optional<String> connectorType = ctx.connectorType != null
                ? Optional.of(parent.extractCreateCatalogToken(ctx.connectorType))
                : Optional.empty();
        Map<String, Literal> props = visitPropertyMap(ctx.propertyList(), parent::extractCreateCatalogToken);
        return new CreateCatalogStatement(name, connectorType, props);
    }

    @Override
    public DropCatalogStatement visitDropCatalog(PangrovaSqlParser.DropCatalogContext ctx) {
        return new DropCatalogStatement(parent.extractIdentifierText(ctx.identifier()));
    }

    @Override
    public ShowCatalogsStatement visitShowCatalogs(PangrovaSqlParser.ShowCatalogsContext ctx) {
        return new ShowCatalogsStatement();
    }

    @Override
    public DescribeCatalogStatement visitDescribeCatalog(PangrovaSqlParser.DescribeCatalogContext ctx) {
        return new DescribeCatalogStatement(parent.extractIdentifierText(ctx.identifier()));
    }

    @Override
    public AlterCatalogStatement visitAlterCatalog(PangrovaSqlParser.AlterCatalogContext ctx) {
        String name = parent.extractIdentifierText(ctx.identifier());
        Map<String, Literal> props = visitPropertyMap(ctx.propertyList(), parent::extractIdentifierText);
        return new AlterCatalogStatement(name, props);
    }

    @Override
    public CallStatement visitCallStatement(PangrovaSqlParser.CallStatementContext ctx) {
        Identifier name = parent.visitQualifiedName(ctx.qualifiedName());
        List<Expression> args = ctx.expression().stream()
                .map(e -> (Expression) parent.visit(e))
                .toList();
        return new CallStatement(name, args);
    }
    @Override
    public CreateTableStatement visitCreateTableColumns(PangrovaSqlParser.CreateTableColumnsContext ctx) {
        Identifier tableName = parent.visitQualifiedName(ctx.qualifiedName());
        boolean ifNotExists = ctx.IF() != null;

        List<CreateTableStatement.ColumnDefinition> columns = new java.util.ArrayList<>();
        List<String> primaryKeys = List.of();
        for (PangrovaSqlParser.TableElementContext elem : ctx.tableElementList().tableElement()) {
            if (elem instanceof PangrovaSqlParser.ColumnDefContext cd) {
                columns.add(buildColumnDef(cd));
            } else if (elem instanceof PangrovaSqlParser.PrimaryKeyDefContext pk) {
                primaryKeys = pk.columnNameList().identifier().stream()
                        .map(parent::extractIdentifierText).toList();
            }
        }

        List<String> partitionCols = visitPartitionColumns(ctx.partitionColumnList());

        List<AlterTableStatement.SortColumn> sortCols = List.of();
        boolean useZOrder = false;
        if (ctx.sortColumnList() != null) {
            sortCols = ctx.sortColumnList().sortColumn().stream()
                    .map(sc -> {
                        String colName = parent.extractIdentifierText(sc.identifier());
                        boolean asc = sc.DESC() == null;
                        return new AlterTableStatement.SortColumn(colName, asc);
                    })
                    .toList();
            useZOrder = ctx.ZORDER() != null;
        }

        Optional<String> comment = extractComment(ctx.STRING_LITERAL());
        Map<String, String> props = visitTableProps(ctx.tableProperties());
        return new CreateTableStatement(tableName, List.copyOf(columns),
                ifNotExists, primaryKeys, partitionCols, sortCols, useZOrder, comment, props);
    }

    @Override
    public org.pangrova.parser.api.ast.statement.CreateTableAsSelectStatement visitCreateTableAsSelect(
            PangrovaSqlParser.CreateTableAsSelectContext ctx) {
        Identifier tableName = parent.visitQualifiedName(ctx.qualifiedName());
        boolean ifNotExists = ctx.IF() != null;
        Statement query = (Statement) parent.visit(ctx.setQuery());
        return new org.pangrova.parser.api.ast.statement.CreateTableAsSelectStatement(tableName, ifNotExists, query);
    }

    @Override
    public DropTableStatement visitDropTable(PangrovaSqlParser.DropTableContext ctx) {
        Identifier tableName = parent.visitQualifiedName(ctx.qualifiedName());
        boolean ifExists = ctx.IF() != null;
        return new DropTableStatement(tableName, ifExists);
    }

    @Override
    public ShowSchemasStatement visitShowSchemas(PangrovaSqlParser.ShowSchemasContext ctx) {
        String catalogName = ctx.identifier() != null
                ? parent.extractIdentifierText(ctx.identifier())
                : "default";
        return new ShowSchemasStatement(catalogName);
    }

    @Override
    public ShowTablesStatement visitShowTables(PangrovaSqlParser.ShowTablesContext ctx) {
        if (ctx.qualifiedName() != null) {
            List<String> parts = ctx.qualifiedName().identifier().stream()
                    .map(parent::extractIdentifierText).toList();
            return new ShowTablesStatement(parts);
        }
        return new ShowTablesStatement(List.of("default"));
    }

    @Override
    public ShowTableControlsStatement visitShowTableControls(
            PangrovaSqlParser.ShowTableControlsContext ctx) {
        if (ctx.qualifiedName() == null) {
            return new ShowTableControlsStatement(List.of());
        }
        List<String> parts = ctx.qualifiedName().identifier().stream()
                .map(parent::extractIdentifierText).toList();
        return new ShowTableControlsStatement(parts);
    }

    @Override
    public DescribeTableStatement visitDescribeTable(PangrovaSqlParser.DescribeTableContext ctx) {
        var name = parent.visitQualifiedName(ctx.qualifiedName());
        var systemTable = AstBuilder.systemTableReference(ctx.qualifiedName(), name);
        return new DescribeTableStatement(systemTable.map(ref -> ref.baseTable()).orElse(name), systemTable,
                ctx.EXTENDED() != null);
    }

    @Override
    public CreateSchemaStatement visitCreateSchema(PangrovaSqlParser.CreateSchemaContext ctx) {
        Identifier schemaName = parent.visitQualifiedName(ctx.qualifiedName());
        boolean ifNotExists = ctx.IF() != null;
        return new CreateSchemaStatement(schemaName, ifNotExists);
    }

    @Override
    public AlterTableStatement visitAlterTableAddColumn(
            PangrovaSqlParser.AlterTableAddColumnContext ctx) {
        Identifier tableName = parent.visitQualifiedName(ctx.qualifiedName());
        PangrovaSqlParser.ColumnDefinitionContext cd = ctx.columnDefinition();
        String colName = parent.extractIdentifierText(cd.identifier());
        DataTypeSpec colType = visitColumnType(cd.columnType());
        Optional<Literal> defaultValue = cd.defaultVal != null
                ? Optional.of((Literal) parent.visit(cd.defaultVal))
                : Optional.empty();
        Optional<AutoEmbeddingColumnSpec> embeddingSpec = buildAutoEmbeddingSpec(
                cd.autoEmbeddingClause());
        return new AlterTableStatement.AddColumn(tableName, colName, colType,
                defaultValue, embeddingSpec);
    }

    @Override
    public AlterTableStatement visitAlterTableDropColumn(
            PangrovaSqlParser.AlterTableDropColumnContext ctx) {
        Identifier tableName = parent.visitQualifiedName(ctx.qualifiedName());
        String colName = parent.extractIdentifierText(ctx.identifier());
        return new AlterTableStatement.DropColumn(tableName, colName);
    }

    @Override
    public AlterTableStatement visitAlterTableRenameColumn(
            PangrovaSqlParser.AlterTableRenameColumnContext ctx) {
        Identifier tableName = parent.visitQualifiedName(ctx.qualifiedName());
        String oldName = parent.extractIdentifierText(ctx.old);
        String newName = parent.extractIdentifierText(ctx.new_);
        return new AlterTableStatement.RenameColumn(tableName, oldName, newName);
    }

    @Override
    public AlterTableStatement visitAlterTableChangeType(
            PangrovaSqlParser.AlterTableChangeTypeContext ctx) {
        Identifier tableName = parent.visitQualifiedName(ctx.qualifiedName());
        String colName = parent.extractIdentifierText(ctx.identifier());
        DataTypeSpec newType = visitColumnType(ctx.columnType());
        return new AlterTableStatement.ChangeColumnType(tableName, colName, newType);
    }

    @Override
    public AlterTableStatement visitAlterTableSetPartitionSpec(
            PangrovaSqlParser.AlterTableSetPartitionSpecContext ctx) {
        Identifier tableName = parent.visitQualifiedName(ctx.qualifiedName());
        List<AlterTableStatement.PartitionTransform> transforms =
                ctx.partitionTransformList().partitionTransform().stream()
                        .map(this::visitPartitionTransformNode)
                        .toList();
        return new AlterTableStatement.SetPartitionSpec(tableName, transforms);
    }

    @Override
    public AlterTableStatement visitAlterTableSetSortOrder(
            PangrovaSqlParser.AlterTableSetSortOrderContext ctx) {
        Identifier tableName = parent.visitQualifiedName(ctx.qualifiedName());
        List<AlterTableStatement.SortColumn> sortCols =
                ctx.sortColumnList().sortColumn().stream()
                        .map(sc -> {
                            String colName = parent.extractIdentifierText(sc.identifier());
                            boolean asc = sc.DESC() == null;
                            return new AlterTableStatement.SortColumn(colName, asc);
                        })
                        .toList();
        boolean useZOrder = ctx.ZORDER() != null;
        return new AlterTableStatement.SetSortOrder(tableName, sortCols, useZOrder);
    }

    @Override
    public AlterTableStatement visitAlterTableRename(
            PangrovaSqlParser.AlterTableRenameContext ctx) {
        Identifier tableName = parent.visitQualifiedName(ctx.qualifiedName(0));
        Identifier newName = parent.visitQualifiedName(ctx.newName);
        return new AlterTableStatement.RenameTable(tableName, newName);
    }

    @Override
    public CreateViewStatement visitCreateView(PangrovaSqlParser.CreateViewContext ctx) {
        Identifier viewName = parent.visitQualifiedName(ctx.qualifiedName());
        boolean ifNotExists = ctx.EXISTS() != null;
        boolean orReplace = ctx.REPLACE() != null;
        var queryCtx = ctx.setQuery();
        String viewSql = parent.tokenStream().getTokenSource().getInputStream().getText(
                org.antlr.v4.runtime.misc.Interval.of(
                        queryCtx.start.getStartIndex(),
                        queryCtx.stop.getStopIndex()));
        return new CreateViewStatement(viewName, ifNotExists, orReplace, viewSql);
    }

    @Override
    public DropViewStatement visitDropView(PangrovaSqlParser.DropViewContext ctx) {
        Identifier viewName = parent.visitQualifiedName(ctx.qualifiedName());
        boolean ifExists = ctx.EXISTS() != null;
        return new DropViewStatement(viewName, ifExists);
    }

    @Override
    public ShowViewsStatement visitShowViews(PangrovaSqlParser.ShowViewsContext ctx) {
        if (ctx.qualifiedName() != null) {
            List<String> parts = ctx.qualifiedName().identifier().stream()
                    .map(parent::extractIdentifierText).toList();
            return new ShowViewsStatement(parts);
        }
        return new ShowViewsStatement(List.of("default"));
    }

    @Override
    public ShowMetadataStatement visitShowSnapshots(PangrovaSqlParser.ShowSnapshotsContext ctx) {
        List<String> parts = ctx.qualifiedName().identifier().stream()
                .map(parent::extractIdentifierText).toList();
        return new ShowMetadataStatement.ShowSnapshots(parts);
    }

    @Override
    public ShowMetadataStatement visitShowFiles(PangrovaSqlParser.ShowFilesContext ctx) {
        List<String> parts = ctx.qualifiedName().identifier().stream()
                .map(parent::extractIdentifierText).toList();
        return new ShowMetadataStatement.ShowFiles(parts);
    }

    @Override
    public ShowMetadataStatement visitShowManifests(PangrovaSqlParser.ShowManifestsContext ctx) {
        List<String> parts = ctx.qualifiedName().identifier().stream()
                .map(parent::extractIdentifierText).toList();
        return new ShowMetadataStatement.ShowManifests(parts);
    }

    @Override
    public ShowMetadataStatement visitShowPartitions(PangrovaSqlParser.ShowPartitionsContext ctx) {
        List<String> parts = ctx.qualifiedName().identifier().stream()
                .map(parent::extractIdentifierText).toList();
        return new ShowMetadataStatement.ShowPartitions(parts);
    }

    private AlterTableStatement.PartitionTransform visitPartitionTransformNode(
            PangrovaSqlParser.PartitionTransformContext ctx) {
        if (ctx instanceof PangrovaSqlParser.FunctionTransformContext ft) {
            String funcName = parent.extractIdentifierText(ft.identifier());
            return AlterTableStatement.PartitionTransform.function(
                    funcName, partitionTransformArguments(funcName, ft.expressionList().expression()));
        }
        if (ctx instanceof PangrovaSqlParser.IdentityTransformContext it) {
            String colName = parent.extractIdentifierText(it.identifier());
            return AlterTableStatement.PartitionTransform.identity(colName);
        }
        throw new IllegalArgumentException("Unknown partition transform: " + ctx.getText());
    }

    private List<String> partitionTransformArguments(
            String functionName, List<PangrovaSqlParser.ExpressionContext> expressions) {
        List<String> arguments = expressions.stream().map(e -> e.getText()).toList();
        int columns = PartitionTransformColumnTokens.columnTokenCount(functionName, arguments);
        if (columns == 0) {
            return arguments;
        }
        List<PangrovaSqlParser.IdentifierContext> identifiers = new java.util.ArrayList<>(columns);
        for (int i = 0; i < columns; i++) {
            if (!(expressions.get(i) instanceof PangrovaSqlParser.PrimaryExprContext primary)
                    || !(primary.primaryExpression() instanceof PangrovaSqlParser.IdentifierExprContext field)
                    || field.qualifiedName().identifier().size() != 1) {
                return arguments;
            }
            identifiers.add(field.qualifiedName().identifier(0));
        }
        List<String> normalized = new java.util.ArrayList<>(arguments);
        for (int i = 0; i < columns; i++) {
            var identifier = identifiers.get(i);
            String column = parent.extractIdentifierText(identifier);
            // Keep the exact quoted token printable in the same dialect.
            if (identifier.QUOTED_IDENTIFIER() == null && identifier.BACKTICK_IDENTIFIER() == null) {
                normalized.set(i, column);
            }
        }
        return List.copyOf(normalized);
    }

    private CreateTableStatement.ColumnDefinition buildColumnDef(
            PangrovaSqlParser.ColumnDefContext ctx) {
        PangrovaSqlParser.ColumnDefinitionContext cd = ctx.columnDefinition();
        String name = parent.extractIdentifierText(cd.identifier());
        DataTypeSpec type = visitColumnType(cd.columnType());
        boolean nullable = cd.NULL() == null; // NOT NULL present means nullable=false
        Optional<Literal> defaultValue = cd.defaultVal != null
                ? Optional.of((Literal) parent.visit(cd.defaultVal))
                : Optional.empty();
        Optional<AutoEmbeddingColumnSpec> embeddingSpec = buildAutoEmbeddingSpec(
                cd.autoEmbeddingClause());
        return new CreateTableStatement.ColumnDefinition(name, type, nullable, defaultValue, embeddingSpec);
    }

    /**
     * Constructs a DataTypeSpec directly from grammar context tokens,
     * avoiding getText() concatenation which loses whitespace in nested types.
     */
    @Override
    public DataTypeSpec visitColumnType(PangrovaSqlParser.ColumnTypeContext ctx) {
        if (ctx.ARRAY() != null) {
            return new DataTypeSpec.ArrayType(visitColumnType(ctx.elementType));
        }
        if (ctx.MAP() != null) {
            return new DataTypeSpec.MapType(
                    visitColumnType(ctx.keyType), visitColumnType(ctx.valueType));
        }
        if (ctx.STRUCT() != null) {
            List<FieldSpec> fields = ctx.structField().stream()
                    .map(sf -> new FieldSpec(
                            parent.extractIdentifierText(sf.fieldName),
                            visitColumnType(sf.fieldType)))
                    .toList();
            return new DataTypeSpec.StructType(fields);
        }
        if (ctx.VECTOR() != null) {
            return buildVectorType(ctx);
        }
        if (ctx.FILE_TYPE_KW() != null) {
            return ctx.MANAGED() != null
                    ? new DataTypeSpec.FileType(FileStorageMode.MANAGED)
                    : DataTypeSpec.FileType.INSTANCE;
        }
        if (ctx.DECIMAL() != null || ctx.NUMERIC() != null) {
            return buildDecimalType(ctx);
        }
        return buildPrimitiveType(ctx);
    }

    private static DataTypeSpec.VectorType buildVectorType(PangrovaSqlParser.ColumnTypeContext ctx) {
        int dimension;
        try {
            dimension = Integer.parseInt(ctx.vectorDim.getText());
        } catch (NumberFormatException e) {
            var loc = new SourceLocation(ctx.vectorDim.getLine(), ctx.vectorDim.getCharPositionInLine(),
                    ctx.vectorDim.getTokenIndex(), ctx.vectorDim.getTokenIndex());
            throw new ParseException(
                    org.pangrova.common.enums.PangrovaErrorCode.PARSER_SYNTAX_ERROR,
                    "Invalid vector dimension: '" + ctx.vectorDim.getText() + "'", loc, e);
        }
        var element = ctx.vectorElementType != null && ctx.vectorElementType.getType() == PangrovaSqlParser.DOUBLE
                ? org.pangrova.types.enums.VectorElementType.DOUBLE
                : org.pangrova.types.enums.VectorElementType.FLOAT;
        return new DataTypeSpec.VectorType(dimension, DistanceMetric.COSINE, element);
    }

    private static DataTypeSpec.DecimalType buildDecimalType(PangrovaSqlParser.ColumnTypeContext ctx) {
        int precision;
        if (ctx.precision != null) {
            try {
                precision = Integer.parseInt(ctx.precision.getText());
            } catch (NumberFormatException e) {
                var loc = new SourceLocation(ctx.precision.getLine(), ctx.precision.getCharPositionInLine(),
                        ctx.precision.getTokenIndex(), ctx.precision.getTokenIndex());
                throw new ParseException(
                        org.pangrova.common.enums.PangrovaErrorCode.PARSER_SYNTAX_ERROR,
                        "Invalid decimal precision: '" + ctx.precision.getText() + "'", loc, e);
            }
        } else {
            precision = DEFAULT_DECIMAL_PRECISION;
        }
        int scale;
        if (ctx.scale != null) {
            try {
                scale = Integer.parseInt(ctx.scale.getText());
            } catch (NumberFormatException e) {
                var loc = new SourceLocation(ctx.scale.getLine(), ctx.scale.getCharPositionInLine(),
                        ctx.scale.getTokenIndex(), ctx.scale.getTokenIndex());
                throw new ParseException(
                        org.pangrova.common.enums.PangrovaErrorCode.PARSER_SYNTAX_ERROR,
                        "Invalid decimal scale: '" + ctx.scale.getText() + "'", loc, e);
            }
        } else {
            scale = 0;
        }
        try {
            return new DataTypeSpec.DecimalType(precision, scale);
        } catch (IllegalArgumentException invalid) {
            var token = ctx.getStart();
            var loc = new SourceLocation(token.getLine(), token.getCharPositionInLine(),
                    token.getTokenIndex(), token.getTokenIndex());
            throw new ParseException(
                    org.pangrova.common.enums.PangrovaErrorCode.PARSER_SYNTAX_ERROR,
                    "Invalid " + token.getText().toUpperCase(java.util.Locale.ROOT)
                            + " declaration: " + invalid.getMessage(), loc, invalid);
        }
    }

    private static final Map<Integer, BaseType> PRIMITIVE_BASE_TYPES = Map.ofEntries(
            Map.entry(PangrovaSqlParser.VARCHAR, BaseType.VARCHAR),
            Map.entry(PangrovaSqlParser.CHAR, BaseType.CHAR),
            Map.entry(PangrovaSqlParser.REAL, BaseType.REAL),
            Map.entry(PangrovaSqlParser.VARBINARY, BaseType.VARBINARY),
            Map.entry(PangrovaSqlParser.BIGINT, BaseType.BIGINT),
            Map.entry(PangrovaSqlParser.INT, BaseType.INTEGER),
            Map.entry(PangrovaSqlParser.INTEGER, BaseType.INTEGER),
            Map.entry(PangrovaSqlParser.DOUBLE, BaseType.DOUBLE),
            Map.entry(PangrovaSqlParser.FLOAT, BaseType.FLOAT),
            Map.entry(PangrovaSqlParser.BOOLEAN, BaseType.BOOLEAN),
            Map.entry(PangrovaSqlParser.DATE, BaseType.DATE),
            Map.entry(PangrovaSqlParser.TIME, BaseType.TIME),
            Map.entry(PangrovaSqlParser.UUID, BaseType.UUID),
            Map.entry(PangrovaSqlParser.TIMESTAMP, BaseType.TIMESTAMP),
            Map.entry(PangrovaSqlParser.TIMESTAMP_NS, BaseType.TIMESTAMP_NS),
            Map.entry(PangrovaSqlParser.STRING_TYPE, BaseType.STRING),
            Map.entry(PangrovaSqlParser.TINYINT, BaseType.TINYINT),
            Map.entry(PangrovaSqlParser.SMALLINT, BaseType.SMALLINT),
            Map.entry(PangrovaSqlParser.VARIANT, BaseType.VARIANT),
            Map.entry(PangrovaSqlParser.GEOMETRY, BaseType.GEOMETRY),
            Map.entry(PangrovaSqlParser.GEOGRAPHY, BaseType.GEOGRAPHY),
            Map.entry(PangrovaSqlParser.BLOB, BaseType.BLOB)
    );

    /**
     * A declared length is part of the type: VARCHAR(8) is not the same contract as VARCHAR. Text that cannot
     * be a length is rejected against the number rather than surfacing as a numeric-parsing failure in planning.
     */
    private static DataTypeSpec.PrimitiveType buildPrimitiveType(PangrovaSqlParser.ColumnTypeContext ctx) {
        BaseType base = resolvePrimitiveBaseType(ctx);
        if (ctx.length == null) {
            return DataTypeSpec.PrimitiveType.of(base);
        }
        try {
            return DataTypeSpec.PrimitiveType.of(base, Integer.parseInt(ctx.length.getText()));
        } catch (IllegalArgumentException invalid) {
            var loc = new SourceLocation(ctx.length.getLine(), ctx.length.getCharPositionInLine(),
                    ctx.length.getTokenIndex(), ctx.length.getTokenIndex());
            throw new ParseException(
                    org.pangrova.common.enums.PangrovaErrorCode.PARSER_SYNTAX_ERROR,
                    "Invalid " + base + " length: '" + ctx.length.getText() + "'", loc, invalid);
        }
    }

    private static BaseType resolvePrimitiveBaseType(PangrovaSqlParser.ColumnTypeContext ctx) {
        BaseType base = PRIMITIVE_BASE_TYPES.get(ctx.getStart().getType());
        if (base == null) {
            var token = ctx.getStart();
            throw new ParseException(
                    org.pangrova.common.enums.PangrovaErrorCode.PARSER_SYNTAX_ERROR,
                    "Unrecognized column type: " + token.getText(),
                    token.getLine(), token.getCharPositionInLine());
        }
        return base;
    }

    private Optional<AutoEmbeddingColumnSpec> buildAutoEmbeddingSpec(
            PangrovaSqlParser.AutoEmbeddingClauseContext ctx) {
        if (ctx == null) {
            return Optional.empty();
        }
        String modelName = stripQuotes(ctx.modelName.getText());
        List<String> sourceColumns = ctx.sourceColumn.stream()
                .map(parent::extractIdentifierText)
                .toList();
        EmbeddingMode mode = EmbeddingMode.SYNC;
        if (ctx.embeddingMode != null && ctx.embeddingMode.getType() == PangrovaSqlParser.ASYNC) {
            mode = EmbeddingMode.ASYNC;
        }
        return Optional.of(new AutoEmbeddingColumnSpec(modelName, sourceColumns, mode));
    }

    private Map<String, String> visitTableProps(PangrovaSqlParser.TablePropertiesContext ctx) {
        if (ctx == null) return Map.of();
        Map<String, String> props = new LinkedHashMap<>();
        for (PangrovaSqlParser.StringPropertyContext sp : ctx.stringPropertyList().stringProperty()) {
            props.put(stripQuotes(sp.key.getText()), stripQuotes(sp.value.getText()));
        }
        return props;
    }

    List<String> visitPartitionColumns(PangrovaSqlParser.PartitionColumnListContext ctx) {
        if (ctx == null) {
            return List.of();
        }
        return ctx.identifier().stream().map(parent::extractIdentifierText).toList();
    }

    Optional<String> extractComment(org.antlr.v4.runtime.tree.TerminalNode node) {
        if (node == null) {
            return Optional.empty();
        }
        String raw = node.getText();
        return Optional.of(raw.substring(1, raw.length() - 1).replace("''", "'"));
    }

    private Map<String, Literal> visitPropertyMap(PangrovaSqlParser.PropertyListContext ctx,
            Function<PangrovaSqlParser.IdentifierContext, String> identifierText) {
        Map<String, Literal> props = new LinkedHashMap<>();
        for (PangrovaSqlParser.PropertyContext prop : ctx.property()) {
            String key = extractPropertyKey(prop, identifierText);
            Literal value = (Literal) parent.visit(prop.literal());
            props.put(key, value);
        }
        return props;
    }

    /** Parses a property list whose values are consumed as text by the caller. */
    Map<String, String> propertyTextMap(PangrovaSqlParser.PropertyListContext ctx) {
        Map<String, String> props = new LinkedHashMap<>();
        for (PangrovaSqlParser.PropertyContext prop : ctx.property()) {
            String key = extractPropertyKey(prop, parent::extractIdentifierText);
            Literal value = (Literal) parent.visit(prop.literal());
            props.put(key, literalText(value));
        }
        return props;
    }

    private static String literalText(Literal literal) {
        LiteralValue value = literal.value();
        if (value instanceof LiteralValue.StringValue stringValue) {
            return stringValue.value();
        }
        if (value instanceof LiteralValue.IntegerValue integerValue) {
            return String.valueOf(integerValue.value());
        }
        if (value instanceof LiteralValue.DecimalValue decimalValue) {
            return decimalValue.value().toPlainString();
        }
        if (value instanceof LiteralValue.BooleanValue booleanValue) {
            return String.valueOf(booleanValue.value());
        }
        return value.toString();
    }

    private static String extractPropertyKey(PangrovaSqlParser.PropertyContext prop,
            Function<PangrovaSqlParser.IdentifierContext, String> identifierText) {
        if (prop.key != null) {
            return identifierText.apply(prop.key);
        }
        return stripQuotes(prop.stringKey.getText());
    }

    static String stripQuotes(String s) {
        if (s.length() >= 2 && s.startsWith("'") && s.endsWith("'")) {
            return s.substring(1, s.length() - 1).replace("''", "'");
        }
        return s;
    }
}
