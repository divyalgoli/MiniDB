package com.minidb.planner;

import com.minidb.catalog.Catalog;
import com.minidb.catalog.Column;
import com.minidb.catalog.DataType;
import com.minidb.catalog.Schema;
import com.minidb.catalog.TableInfo;
import com.minidb.catalog.TableMetadata;
import com.minidb.catalog.Value;
import com.minidb.common.Utf8Codec;
import com.minidb.index.IndexInfo;
import com.minidb.index.IndexKey;
import com.minidb.index.IndexManager;
import com.minidb.index.IndexMetadata;
import com.minidb.sql.Expression;
import com.minidb.sql.SqlType;
import com.minidb.sql.Statement;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Binds parsed SQL {@link Statement} ASTs against {@link Catalog}, validates types and
 * nullability rules, produces a {@link LogicalPlan}, and lowers it to a {@link PhysicalPlan}.
 */
public final class Planner {

    public PhysicalPlan plan(Statement statement, Catalog catalog) {
        return plan(statement, catalog, null);
    }

    public PhysicalPlan plan(Statement statement, Catalog catalog, IndexManager indexManager) {
        Objects.requireNonNull(statement, "statement must not be null");
        Objects.requireNonNull(catalog, "catalog must not be null");
        LogicalPlan logical = planLogical(statement, catalog, indexManager);
        return Optimizer.optimize(logical, indexManager);
    }

    public LogicalPlan planLogical(Statement statement, Catalog catalog) {
        return planLogical(statement, catalog, null);
    }

    public LogicalPlan planLogical(Statement statement, Catalog catalog, IndexManager indexManager) {
        Objects.requireNonNull(statement, "statement must not be null");
        Objects.requireNonNull(catalog, "catalog must not be null");
        return switch (statement) {
            case Statement.CreateTableStmt create -> planCreateTable(create, catalog);
            case Statement.CreateIndexStmt createIdx -> planCreateIndex(createIdx, catalog, indexManager);
            case Statement.InsertStmt insert -> planInsert(insert, catalog);
            case Statement.SelectStmt select -> planSelect(select, catalog);
            case Statement.UpdateStmt update -> planUpdate(update, catalog);
            case Statement.DeleteStmt delete -> planDelete(delete, catalog);
            case Statement.BeginStmt ignored -> new LogicalPlan.LogicalBeginTx();
            case Statement.CommitStmt ignored -> new LogicalPlan.LogicalCommitTx();
            case Statement.RollbackStmt ignored -> new LogicalPlan.LogicalRollbackTx();
            case Statement.SavepointStmt sp -> new LogicalPlan.LogicalSavepoint(requireSavepointName(sp.name()));
            case Statement.RollbackToSavepointStmt sp ->
                    new LogicalPlan.LogicalRollbackToSavepoint(requireSavepointName(sp.name()));
            case Statement.ReleaseSavepointStmt sp ->
                    new LogicalPlan.LogicalReleaseSavepoint(requireSavepointName(sp.name()));
        };
    }

    private static String requireSavepointName(String name) {
        if (name == null || name.isBlank()) {
            throw new PlanningException("Savepoint name must not be blank");
        }
        return name;
    }

    public PhysicalPlan planPhysical(LogicalPlan logical) {
        return Optimizer.optimize(logical, null);
    }

    private LogicalPlan planCreateIndex(
            Statement.CreateIndexStmt stmt,
            Catalog catalog,
            IndexManager indexManager
    ) {
        if (stmt.indexName().isBlank()) {
            throw new PlanningException("Index name must not be blank");
        }
        try {
            byte[] nameBytes = Utf8Codec.encode(stmt.indexName());
            if (nameBytes.length > IndexMetadata.MAX_INDEX_NAME_BYTES) {
                throw new PlanningException(
                        "Index name exceeds " + IndexMetadata.MAX_INDEX_NAME_BYTES + " UTF-8 bytes"
                );
            }
        } catch (IllegalArgumentException ex) {
            throw new PlanningException("Invalid index name: " + ex.getMessage(), ex);
        }

        TableInfo table = requireTable(catalog, stmt.tableName());
        int colIdx = resolveColumnIndex(table.schema(), stmt.columnName(), stmt.tableName());
        Column col = table.schema().getColumn(colIdx);
        if (col.type() == DataType.VARCHAR && col.maxLength() > IndexKey.MAX_INDEX_KEY_BYTES) {
            throw new PlanningException(
                    "Cannot index VARCHAR(" + col.maxLength() + ") column '" + col.name()
                            + "': exceeds MAX_INDEX_KEY_BYTES (" + IndexKey.MAX_INDEX_KEY_BYTES + ")"
            );
        }

        if (indexManager != null) {
            indexManager.ensureTableConsistent(table.tableId());
            if (indexManager.getIndex(stmt.indexName()).isPresent()) {
                throw new PlanningException("Index already exists: " + stmt.indexName());
            }
            for (IndexInfo existing : indexManager.getUsableIndexesForTable(table.tableId())) {
                if (existing.columnIndex() == colIdx) {
                    throw new PlanningException(
                            "An index already exists on " + table.name() + "(" + col.name() + ")"
                    );
                }
            }
        }

        return new LogicalPlan.LogicalCreateIndex(stmt.indexName(), table, colIdx);
    }

    private LogicalPlan planCreateTable(Statement.CreateTableStmt stmt, Catalog catalog) {
        if (catalog.hasTable(stmt.tableName())) {
            throw new PlanningException("Table already exists: " + stmt.tableName());
        }
        List<Column> columns = new ArrayList<>(stmt.columns().size());
        for (Statement.ColumnDef def : stmt.columns()) {
            DataType dataType = toDataType(def.type());
            try {
                if (dataType == DataType.VARCHAR) {
                    int len = def.varcharLength() != null ? def.varcharLength() : -1;
                    columns.add(Column.varchar(def.name(), len, def.nullable()));
                } else {
                    columns.add(new Column(def.name(), dataType, dataType.getFixedSizeBytes(), def.nullable()));
                }
            } catch (IllegalArgumentException ex) {
                throw new PlanningException("Invalid column definition '" + def.name() + "': " + ex.getMessage(), ex);
            }
        }
        Schema schema;
        try {
            schema = new Schema(columns);
            new TableMetadata(1, stmt.tableName(), schema, 1);
        } catch (IllegalArgumentException ex) {
            throw new PlanningException("Invalid table definition '" + stmt.tableName() + "': " + ex.getMessage(), ex);
        }
        return new LogicalPlan.LogicalCreateTable(stmt.tableName(), schema);
    }

    private LogicalPlan planInsert(Statement.InsertStmt stmt, Catalog catalog) {
        TableInfo table = requireTable(catalog, stmt.tableName());
        Schema schema = table.schema();
        int totalCols = schema.getColumnCount();

        int[] targetIndices;
        Map<Integer, Integer> tableColToInputPos = new HashMap<>();

        if (stmt.columnNames().isEmpty()) {
            targetIndices = new int[totalCols];
            for (int i = 0; i < totalCols; i++) {
                targetIndices[i] = i;
                tableColToInputPos.put(i, i);
            }
        } else {
            targetIndices = new int[stmt.columnNames().size()];
            Set<Integer> seen = new HashSet<>();
            for (int i = 0; i < stmt.columnNames().size(); i++) {
                String colName = stmt.columnNames().get(i);
                int colIdx = resolveColumnIndex(schema, colName, stmt.tableName());
                if (!seen.add(colIdx)) {
                    throw new PlanningException("Duplicate target column in INSERT: " + colName);
                }
                targetIndices[i] = colIdx;
                tableColToInputPos.put(colIdx, i);
            }

            // Reject omitted NOT NULL columns upfront.
            for (int colIdx = 0; colIdx < totalCols; colIdx++) {
                if (!tableColToInputPos.containsKey(colIdx) && !schema.getColumn(colIdx).nullable()) {
                    throw new PlanningException(
                            "Missing value for NOT NULL column '" + schema.getColumn(colIdx).name() + "'"
                    );
                }
            }
        }

        List<List<BoundExpression>> boundRows = new ArrayList<>(stmt.rows().size());
        for (List<Expression> rawRow : stmt.rows()) {
            if (rawRow.size() != targetIndices.length) {
                throw new PlanningException(
                        "INSERT column count (" + targetIndices.length
                                + ") does not match VALUES count (" + rawRow.size() + ")"
                );
            }
            List<BoundExpression> fullRow = new ArrayList<>(totalCols);
            for (int colIdx = 0; colIdx < totalCols; colIdx++) {
                Column targetCol = schema.getColumn(colIdx);
                Integer inputPos = tableColToInputPos.get(colIdx);
                if (inputPos == null) {
                    fullRow.add(new BoundExpression.BoundLiteral(Value.ofNull(targetCol.type())));
                } else {
                    Expression rawExpr = rawRow.get(inputPos);
                    fullRow.add(bindAssignment(rawExpr, null, targetCol));
                }
            }
            boundRows.add(fullRow);
        }

        return new LogicalPlan.LogicalInsert(table, boundRows);
    }

    private LogicalPlan planSelect(Statement.SelectStmt stmt, Catalog catalog) {
        TableInfo table = requireTable(catalog, stmt.tableName());
        Schema tableSchema = table.schema();

        LogicalPlan plan = new LogicalPlan.LogicalSeqScan(table);
        if (stmt.whereClause() != null) {
            BoundExpression predicate = bindWhere(stmt.whereClause(), tableSchema);
            plan = new LogicalPlan.LogicalFilter(plan, predicate);
        }

        if (stmt.selectAll()) {
            return plan;
        }

        List<BoundExpression> boundProjections = new ArrayList<>(stmt.projections().size());
        List<Column> outputColumns = new ArrayList<>(stmt.projections().size());
        Set<String> usedOutputNames = new HashSet<>();

        for (int i = 0; i < stmt.projections().size(); i++) {
            Expression rawProj = stmt.projections().get(i);
            BoundExpression bound = bindExpression(rawProj, tableSchema);
            if (bound.type() == null) {
                throw new PlanningException("Cannot infer data type for NULL in SELECT projection");
            }
            boundProjections.add(bound);

            String baseName = (bound instanceof BoundExpression.BoundColumnRef ref)
                    ? ref.columnName()
                    : "expression_" + (i + 1);
            String uniqueName = makeUniqueColumnName(baseName, usedOutputNames);

            Column outCol = buildOutputColumn(uniqueName, bound);
            outputColumns.add(outCol);
        }

        return new LogicalPlan.LogicalProject(plan, new Schema(outputColumns), boundProjections);
    }

    private LogicalPlan planUpdate(Statement.UpdateStmt stmt, Catalog catalog) {
        TableInfo table = requireTable(catalog, stmt.tableName());
        Schema schema = table.schema();

        Set<Integer> seenTargets = new HashSet<>();
        List<LogicalPlan.BoundAssignment> assignments = new ArrayList<>(stmt.assignments().size());
        for (Statement.Assignment assign : stmt.assignments()) {
            int colIdx = resolveColumnIndex(schema, assign.columnName(), stmt.tableName());
            if (!seenTargets.add(colIdx)) {
                throw new PlanningException("Duplicate target column in UPDATE: " + assign.columnName());
            }
            BoundExpression boundVal = bindAssignment(assign.value(), schema, schema.getColumn(colIdx));
            assignments.add(new LogicalPlan.BoundAssignment(colIdx, boundVal));
        }

        LogicalPlan child = new LogicalPlan.LogicalSeqScan(table);
        if (stmt.whereClause() != null) {
            child = new LogicalPlan.LogicalFilter(child, bindWhere(stmt.whereClause(), schema));
        }
        return new LogicalPlan.LogicalUpdate(table, child, assignments);
    }

    private LogicalPlan planDelete(Statement.DeleteStmt stmt, Catalog catalog) {
        TableInfo table = requireTable(catalog, stmt.tableName());
        LogicalPlan child = new LogicalPlan.LogicalSeqScan(table);
        if (stmt.whereClause() != null) {
            child = new LogicalPlan.LogicalFilter(child, bindWhere(stmt.whereClause(), table.schema()));
        }
        return new LogicalPlan.LogicalDelete(table, child);
    }

    private BoundExpression bindWhere(Expression expr, Schema rowSchema) {
        BoundExpression bound = bindExpression(expr, rowSchema);
        if (bound.type() == null) {
            throw new PlanningException("Cannot infer data type for NULL in WHERE clause");
        }
        if (bound.type() != DataType.BOOLEAN) {
            throw new PlanningException("WHERE clause must evaluate to BOOLEAN, got " + bound.type());
        }
        return bound;
    }

    private BoundExpression bindAssignment(Expression rawExpr, Schema rowSchema, Column targetCol) {
        BoundExpression bound = bindExpression(rawExpr, rowSchema);
        if (bound instanceof BoundExpression.BoundUntypedNull) {
            if (!targetCol.nullable()) {
                throw new PlanningException("Column '" + targetCol.name() + "' is NOT NULL");
            }
            return new BoundExpression.BoundLiteral(Value.ofNull(targetCol.type()));
        }

        if (bound instanceof BoundExpression.BoundLiteral(Value val)) {
            if (val.isNull() && !targetCol.nullable()) {
                throw new PlanningException("Column '" + targetCol.name() + "' is NOT NULL");
            }
            if (!val.isNull() && targetCol.type() == DataType.VARCHAR && val.getType() == DataType.VARCHAR) {
                int byteLen = val.asString().getBytes(StandardCharsets.UTF_8).length;
                if (byteLen > targetCol.maxLength()) {
                    throw new PlanningException(
                            "String literal for column '" + targetCol.name() + "' exceeds VARCHAR("
                                    + targetCol.maxLength() + ") limit"
                    );
                }
            }
        }

        DataType sourceType = bound.type();
        DataType targetType = targetCol.type();
        if (sourceType == targetType) {
            return bound;
        }
        if (isWideningAllowed(sourceType, targetType)) {
            return new BoundExpression.BoundCast(bound, targetType);
        }
        throw new PlanningException(
                "Cannot assign " + sourceType + " to column '" + targetCol.name() + "' of type " + targetType
        );
    }

    private BoundExpression bindExpression(Expression expr, Schema rowSchema) {
        return switch (expr) {
            case Expression.LiteralExpr lit -> bindLiteral(lit);
            case Expression.ColumnRefExpr ref -> bindColumnRef(ref, rowSchema);
            case Expression.UnaryExpr unary -> bindUnary(unary, rowSchema);
            case Expression.BinaryExpr binary -> bindBinary(binary, rowSchema);
            case Expression.IsNullExpr isNull ->
                    new BoundExpression.BoundIsNull(bindExpression(isNull.operand(), rowSchema), isNull.negated());
        };
    }

    private BoundExpression bindLiteral(Expression.LiteralExpr lit) {
        return switch (lit.kind()) {
            case INTEGER -> parsePositiveIntegerLiteral(lit.rawValue());
            case DOUBLE -> {
                try {
                    yield new BoundExpression.BoundLiteral(Value.ofDouble(Double.parseDouble(lit.rawValue())));
                } catch (NumberFormatException ex) {
                    throw new PlanningException("Invalid DOUBLE literal: " + lit.rawValue(), ex);
                }
            }
            case STRING -> {
                try {
                    yield new BoundExpression.BoundLiteral(Value.ofVarchar(lit.rawValue()));
                } catch (IllegalArgumentException ex) {
                    throw new PlanningException(ex.getMessage(), ex);
                }
            }
            case BOOLEAN -> new BoundExpression.BoundLiteral(
                    Value.ofBoolean(Boolean.parseBoolean(lit.rawValue()))
            );
            case NULL -> new BoundExpression.BoundUntypedNull();
        };
    }

    private BoundExpression bindColumnRef(Expression.ColumnRefExpr ref, Schema rowSchema) {
        if (rowSchema == null) {
            throw new PlanningException(
                    "Column reference '" + ref.columnName() + "' is not allowed without a table row context"
            );
        }
        int idx;
        try {
            idx = rowSchema.getColumnIndex(ref.columnName());
        } catch (IllegalArgumentException ex) {
            throw new PlanningException("Unknown column: " + ref.columnName(), ex);
        }
        Column col = rowSchema.getColumn(idx);
        return new BoundExpression.BoundColumnRef(idx, col.name(), col.type(), col.maxLength(), col.nullable());
    }

    private BoundExpression bindUnary(Expression.UnaryExpr unary, Schema rowSchema) {
        if (unary.op() != Expression.UnaryOp.NOT
                && unary.operand() instanceof Expression.LiteralExpr lit
                && lit.kind() == Expression.LiteralKind.INTEGER) {
            if (unary.op() == Expression.UnaryOp.NEG) {
                return parseNegatedIntegerLiteral(lit.rawValue());
            }
            return parsePositiveIntegerLiteral(lit.rawValue());
        }

        BoundExpression operand = bindExpression(unary.operand(), rowSchema);
        if (unary.op() == Expression.UnaryOp.NOT) {
            if (operand instanceof BoundExpression.BoundUntypedNull) {
                operand = new BoundExpression.BoundLiteral(Value.ofNull(DataType.BOOLEAN));
            }
            if (operand.type() != DataType.BOOLEAN) {
                throw new PlanningException("NOT requires BOOLEAN operand, got " + operand.type());
            }
            return new BoundExpression.BoundUnary(Expression.UnaryOp.NOT, operand, DataType.BOOLEAN, operand.nullable());
        }

        if (operand instanceof BoundExpression.BoundUntypedNull) {
            throw new PlanningException("Cannot infer data type for NULL in unary arithmetic expression");
        }
        if (!isNumeric(operand.type())) {
            throw new PlanningException(
                    "Unary '" + unary.op() + "' requires numeric operand, got " + operand.type()
            );
        }
        return new BoundExpression.BoundUnary(unary.op(), operand, operand.type(), operand.nullable());
    }

    private BoundExpression bindBinary(Expression.BinaryExpr binary, Schema rowSchema) {
        BoundExpression left = bindExpression(binary.left(), rowSchema);
        BoundExpression right = bindExpression(binary.right(), rowSchema);
        Expression.BinaryOp op = binary.op();

        if (op == Expression.BinaryOp.AND || op == Expression.BinaryOp.OR) {
            if (left instanceof BoundExpression.BoundUntypedNull) {
                left = new BoundExpression.BoundLiteral(Value.ofNull(DataType.BOOLEAN));
            }
            if (right instanceof BoundExpression.BoundUntypedNull) {
                right = new BoundExpression.BoundLiteral(Value.ofNull(DataType.BOOLEAN));
            }
            if (left.type() != DataType.BOOLEAN || right.type() != DataType.BOOLEAN) {
                throw new PlanningException(
                        op + " requires BOOLEAN operands, got " + left.type() + " and " + right.type()
                );
            }
            return new BoundExpression.BoundBinary(
                    op, left, right, DataType.BOOLEAN, DataType.BOOLEAN, left.nullable() || right.nullable()
            );
        }

        if (left instanceof BoundExpression.BoundUntypedNull && right instanceof BoundExpression.BoundUntypedNull) {
            throw new PlanningException("Cannot infer data type for binary operation with untyped NULLs");
        }
        if (left instanceof BoundExpression.BoundUntypedNull) {
            left = new BoundExpression.BoundLiteral(Value.ofNull(right.type()));
        } else if (right instanceof BoundExpression.BoundUntypedNull) {
            right = new BoundExpression.BoundLiteral(Value.ofNull(left.type()));
        }

        boolean nullable = left.nullable() || right.nullable();

        if (op == Expression.BinaryOp.ADD || op == Expression.BinaryOp.SUB
                || op == Expression.BinaryOp.MUL || op == Expression.BinaryOp.DIV) {
            if (!isNumeric(left.type()) || !isNumeric(right.type())) {
                throw new PlanningException(
                        "Arithmetic operator " + op + " requires numeric operands, got "
                                + left.type() + " and " + right.type()
                );
            }
            DataType promoted = promoteNumeric(left.type(), right.type());
            return new BoundExpression.BoundBinary(op, left, right, promoted, promoted, nullable);
        }

        // Comparison operators
        DataType comparisonType;
        if (isNumeric(left.type()) && isNumeric(right.type())) {
            comparisonType = promoteNumeric(left.type(), right.type());
        } else if (left.type() == right.type()) {
            comparisonType = left.type();
        } else {
            throw new PlanningException(
                    "Incompatible comparison types: " + left.type() + " and " + right.type()
            );
        }
        return new BoundExpression.BoundBinary(op, left, right, DataType.BOOLEAN, comparisonType, nullable);
    }

    private static BoundExpression parsePositiveIntegerLiteral(String digits) {
        try {
            return new BoundExpression.BoundLiteral(Value.ofInt(Integer.parseInt(digits)));
        } catch (NumberFormatException ignored) {
            try {
                return new BoundExpression.BoundLiteral(Value.ofBigInt(Long.parseLong(digits)));
            } catch (NumberFormatException ex) {
                throw new PlanningException("Integer literal out of BIGINT range: " + digits, ex);
            }
        }
    }

    private static BoundExpression parseNegatedIntegerLiteral(String digits) {
        String negated = "-" + digits;
        try {
            return new BoundExpression.BoundLiteral(Value.ofInt(Integer.parseInt(negated)));
        } catch (NumberFormatException ignored) {
            try {
                return new BoundExpression.BoundLiteral(Value.ofBigInt(Long.parseLong(negated)));
            } catch (NumberFormatException ex) {
                throw new PlanningException("Integer literal out of BIGINT range: " + negated, ex);
            }
        }
    }

    private static Column buildOutputColumn(String name, BoundExpression bound) {
        DataType type = bound.type();
        if (type == DataType.VARCHAR) {
            int maxLen;
            if (bound instanceof BoundExpression.BoundColumnRef ref) {
                maxLen = ref.maxLength();
            } else if (bound instanceof BoundExpression.BoundLiteral(Value val) && !val.isNull()) {
                maxLen = Math.max(1, val.asString().getBytes(StandardCharsets.UTF_8).length);
            } else {
                maxLen = 255;
            }
            return Column.varchar(name, maxLen, bound.nullable());
        }
        return new Column(name, type, type.getFixedSizeBytes(), bound.nullable());
    }

    private static String makeUniqueColumnName(String baseName, Set<String> usedLowerNames) {
        if (usedLowerNames.add(baseName.toLowerCase(Locale.ROOT))) {
            return baseName;
        }
        int suffix = 2;
        while (true) {
            String candidate = baseName + "_" + suffix;
            if (usedLowerNames.add(candidate.toLowerCase(Locale.ROOT))) {
                return candidate;
            }
            suffix++;
        }
    }

    private static TableInfo requireTable(Catalog catalog, String tableName) {
        return catalog.getTable(tableName)
                .orElseThrow(() -> new PlanningException("Unknown table: " + tableName));
    }

    private static int resolveColumnIndex(Schema schema, String colName, String tableName) {
        try {
            return schema.getColumnIndex(colName);
        } catch (IllegalArgumentException ex) {
            throw new PlanningException("Unknown column '" + colName + "' in table '" + tableName + "'", ex);
        }
    }

    private static DataType toDataType(SqlType sqlType) {
        return switch (sqlType) {
            case INT -> DataType.INT;
            case BIGINT -> DataType.BIGINT;
            case DOUBLE -> DataType.DOUBLE;
            case BOOLEAN -> DataType.BOOLEAN;
            case VARCHAR -> DataType.VARCHAR;
        };
    }

    private static boolean isNumeric(DataType type) {
        return type == DataType.INT || type == DataType.BIGINT || type == DataType.DOUBLE;
    }

    private static DataType promoteNumeric(DataType a, DataType b) {
        if (a == DataType.DOUBLE || b == DataType.DOUBLE) {
            return DataType.DOUBLE;
        }
        if (a == DataType.BIGINT || b == DataType.BIGINT) {
            return DataType.BIGINT;
        }
        return DataType.INT;
    }

    private static boolean isWideningAllowed(DataType source, DataType target) {
        return (source == DataType.INT && (target == DataType.BIGINT || target == DataType.DOUBLE))
                || (source == DataType.BIGINT && target == DataType.DOUBLE);
    }
}
