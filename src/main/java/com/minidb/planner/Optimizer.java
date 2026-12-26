package com.minidb.planner;

import com.minidb.catalog.DataType;
import com.minidb.catalog.TableInfo;
import com.minidb.catalog.Value;
import com.minidb.common.Utf8Codec;
import com.minidb.index.IndexInfo;
import com.minidb.index.IndexKey;
import com.minidb.index.IndexManager;
import com.minidb.index.IndexRange;
import com.minidb.sql.Expression;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * Rule-based physical optimizer that replaces eligible {@code LogicalFilter(LogicalSeqScan)} subtrees
 * with {@link PhysicalPlan.IndexScanPlan} plus any remaining residual filter conjuncts.
 */
public final class Optimizer {

    private Optimizer() {
    }

    public static PhysicalPlan optimize(LogicalPlan logical, IndexManager indexManager) {
        Objects.requireNonNull(logical, "logical plan must not be null");
        return switch (logical) {
            case LogicalPlan.LogicalCreateTable create ->
                    new PhysicalPlan.CreateTablePlan(create.tableName(), create.schema());
            case LogicalPlan.LogicalCreateIndex createIndex -> {
                if (indexManager != null) {
                    indexManager.ensureTableConsistent(createIndex.table().tableId());
                }
                yield new PhysicalPlan.CreateIndexPlan(
                        createIndex.indexName(),
                        createIndex.table(),
                        createIndex.columnIndex()
                );
            }
            case LogicalPlan.LogicalInsert insert -> {
                if (indexManager != null) {
                    indexManager.ensureTableConsistent(insert.table().tableId());
                }
                yield new PhysicalPlan.InsertPlan(insert.table(), insert.rows());
            }
            case LogicalPlan.LogicalSeqScan scan -> {
                if (indexManager != null) {
                    indexManager.ensureTableConsistent(scan.table().tableId());
                }
                yield new PhysicalPlan.SeqScanPlan(scan.table());
            }
            case LogicalPlan.LogicalIndexScan idxScan -> {
                if (indexManager != null) {
                    indexManager.ensureTableConsistent(idxScan.table().tableId());
                }
                yield new PhysicalPlan.IndexScanPlan(idxScan.table(), idxScan.index(), idxScan.range());
            }
            case LogicalPlan.LogicalFilter filter -> optimizeFilter(filter, indexManager);
            case LogicalPlan.LogicalProject project -> new PhysicalPlan.ProjectPlan(
                    optimize(project.child(), indexManager),
                    project.outputSchema(),
                    project.projections()
            );
            case LogicalPlan.LogicalUpdate update -> {
                if (indexManager != null) {
                    indexManager.ensureTableConsistent(update.table().tableId());
                }
                yield new PhysicalPlan.UpdatePlan(
                        update.table(),
                        optimize(update.child(), indexManager),
                        update.assignments()
                );
            }
            case LogicalPlan.LogicalDelete delete -> {
                if (indexManager != null) {
                    indexManager.ensureTableConsistent(delete.table().tableId());
                }
                yield new PhysicalPlan.DeletePlan(delete.table(), optimize(delete.child(), indexManager));
            }
            case LogicalPlan.LogicalBeginTx ignored -> new PhysicalPlan.BeginTxPlan();
            case LogicalPlan.LogicalCommitTx ignored -> new PhysicalPlan.CommitTxPlan();
            case LogicalPlan.LogicalRollbackTx ignored -> new PhysicalPlan.RollbackTxPlan();
            case LogicalPlan.LogicalSavepoint sp -> new PhysicalPlan.SavepointPlan(sp.name());
            case LogicalPlan.LogicalRollbackToSavepoint sp -> new PhysicalPlan.RollbackToSavepointPlan(sp.name());
            case LogicalPlan.LogicalReleaseSavepoint sp -> new PhysicalPlan.ReleaseSavepointPlan(sp.name());
        };
    }

    private static PhysicalPlan optimizeFilter(LogicalPlan.LogicalFilter filter, IndexManager indexManager) {
        if (filter.child() instanceof LogicalPlan.LogicalSeqScan(TableInfo table)) {
            if (indexManager == null) {
                return new PhysicalPlan.FilterPlan(new PhysicalPlan.SeqScanPlan(table), filter.predicate());
            }
            List<IndexInfo> tableIndexes = indexManager.getUsableIndexesForTable(table.tableId());
            if (tableIndexes.isEmpty()) {
                return new PhysicalPlan.FilterPlan(new PhysicalPlan.SeqScanPlan(table), filter.predicate());
            }

            List<BoundExpression> conjuncts = new ArrayList<>();
            flattenAnd(filter.predicate(), conjuncts);

            Candidate best = selectBestCandidate(tableIndexes, conjuncts);
            if (best == null) {
                return new PhysicalPlan.FilterPlan(new PhysicalPlan.SeqScanPlan(table), filter.predicate());
            }

            PhysicalPlan scanPlan = new PhysicalPlan.IndexScanPlan(table, best.index(), best.range());
            BoundExpression residual = combineResidualConjuncts(conjuncts, best.consumedIndices());
            return residual == null ? scanPlan : new PhysicalPlan.FilterPlan(scanPlan, residual);
        }

        return new PhysicalPlan.FilterPlan(optimize(filter.child(), indexManager), filter.predicate());
    }

    private static void flattenAnd(BoundExpression expr, List<BoundExpression> out) {
        if (expr instanceof BoundExpression.BoundBinary bin
                && bin.op() == Expression.BinaryOp.AND) {
            flattenAnd(bin.left(), out);
            flattenAnd(bin.right(), out);
        } else {
            out.add(expr);
        }
    }

    private static Candidate selectBestCandidate(List<IndexInfo> indexes, List<BoundExpression> conjuncts) {
        List<IndexInfo> sortedIndexes = indexes.stream()
                .sorted(Comparator.comparingInt(IndexInfo::columnIndex))
                .toList();

        Candidate best = null;
        for (IndexInfo index : sortedIndexes) {
            RangeBuilder builder = new RangeBuilder(index.keyType());
            List<Integer> consumed = new ArrayList<>();
            for (int i = 0; i < conjuncts.size(); i++) {
                ColumnComparison cmp = extractColumnComparison(conjuncts.get(i), index.columnIndex(), index.keyType());
                if (cmp != null && builder.accept(cmp)) {
                    consumed.add(i);
                }
            }
            if (!consumed.isEmpty()) {
                IndexRange range = builder.build();
                int score = scoreRange(range);
                if (best == null || score > best.score()) {
                    best = new Candidate(index, range, consumed, score);
                }
            }
        }
        return best;
    }

    private static int scoreRange(IndexRange range) {
        if (range.lowKey() != null && range.highKey() != null) {
            if (range.lowInclusive() && range.highInclusive()
                    && range.lowKey().compareTo(range.highKey()) == 0) {
                // Exact equality lookup has highest selectivity priority.
                return 3;
            }
            return 2;
        }
        return 1;
    }

    private static BoundExpression combineResidualConjuncts(
            List<BoundExpression> conjuncts,
            List<Integer> consumedIndices
    ) {
        boolean[] skipped = new boolean[conjuncts.size()];
        for (int idx : consumedIndices) {
            skipped[idx] = true;
        }
        BoundExpression combined = null;
        for (int i = 0; i < conjuncts.size(); i++) {
            if (skipped[i]) {
                continue;
            }
            BoundExpression expr = conjuncts.get(i);
            if (combined == null) {
                combined = expr;
            } else {
                combined = new BoundExpression.BoundBinary(
                        Expression.BinaryOp.AND,
                        combined,
                        expr,
                        DataType.BOOLEAN,
                        DataType.BOOLEAN,
                        combined.nullable() || expr.nullable()
                );
            }
        }
        return combined;
    }

    private static ColumnComparison extractColumnComparison(
            BoundExpression expr,
            int targetColIdx,
            DataType indexType
    ) {
        if (!(expr instanceof BoundExpression.BoundBinary bin)) {
            return null;
        }
        Expression.BinaryOp op = bin.op();
        if (op != Expression.BinaryOp.EQ
                && op != Expression.BinaryOp.LT
                && op != Expression.BinaryOp.LTE
                && op != Expression.BinaryOp.GT
                && op != Expression.BinaryOp.GTE) {
            return null;
        }

        BoundExpression.BoundColumnRef colRef;
        BoundExpression.BoundLiteral literal;
        Expression.BinaryOp normalizedOp;

        if (bin.left() instanceof BoundExpression.BoundColumnRef leftCol
                && bin.right() instanceof BoundExpression.BoundLiteral rightLit) {
            colRef = leftCol;
            literal = rightLit;
            normalizedOp = op;
        } else if (bin.left() instanceof BoundExpression.BoundLiteral leftLit
                && bin.right() instanceof BoundExpression.BoundColumnRef rightCol) {
            colRef = rightCol;
            literal = leftLit;
            normalizedOp = flipComparison(op);
        } else {
            return null;
        }

        if (colRef.columnIndex() != targetColIdx) {
            return null;
        }

        IndexKey convertedKey = toExactIndexKey(literal.value(), indexType);
        if (convertedKey == null) {
            return null;
        }
        return new ColumnComparison(normalizedOp, convertedKey);
    }

    private static Expression.BinaryOp flipComparison(Expression.BinaryOp op) {
        return switch (op) {
            case EQ -> Expression.BinaryOp.EQ;
            case LT -> Expression.BinaryOp.GT;
            case LTE -> Expression.BinaryOp.GTE;
            case GT -> Expression.BinaryOp.LT;
            case GTE -> Expression.BinaryOp.LTE;
            default -> throw new IllegalArgumentException("Unexpected comparison op: " + op);
        };
    }

    /**
     * Converts a literal to an {@link IndexKey} of {@code indexType} only when index lookup has
     * exact equivalence with SQL expression comparison. Returns {@code null} to fall back to SeqScan.
     */
    private static IndexKey toExactIndexKey(Value val, DataType indexType) {
        if (val == null || val.isNull()) {
            return null;
        }
        DataType valType = val.getType();
        if (valType == indexType) {
            if (indexType == DataType.DOUBLE && Double.isNaN(val.asDouble())) {
                return null;
            }
            if (indexType == DataType.VARCHAR
                    && Utf8Codec.encode(val.asString()).length > IndexKey.MAX_INDEX_KEY_BYTES) {
                return null;
            }
            return IndexKey.of(val);
        }
        if (indexType == DataType.BIGINT && valType == DataType.INT) {
            return IndexKey.of(Value.ofBigInt(val.asInt()));
        }
        if (indexType == DataType.DOUBLE && (valType == DataType.INT || valType == DataType.BIGINT)) {
            double d = valType == DataType.INT ? val.asInt() : (double) val.asLong();
            return IndexKey.of(Value.ofDouble(d));
        }
        if (indexType == DataType.INT && valType == DataType.BIGINT) {
            long l = val.asLong();
            if (l >= Integer.MIN_VALUE && l <= Integer.MAX_VALUE) {
                return IndexKey.of(Value.ofInt((int) l));
            }
            return null;
        }
        return null;
    }

    private record ColumnComparison(Expression.BinaryOp op, IndexKey key) {
    }

    private record Candidate(
            IndexInfo index,
            IndexRange range,
            List<Integer> consumedIndices,
            int score
    ) {
    }

    private static final class RangeBuilder {
        private final DataType expectedType;
        private IndexKey lowKey;
        private boolean lowInclusive;
        private IndexKey highKey;
        private boolean highInclusive;

        private RangeBuilder(DataType expectedType) {
            this.expectedType = expectedType;
        }

        private boolean accept(ColumnComparison cmp) {
            IndexKey k = cmp.key();
            if (k.getType() != expectedType) {
                return false;
            }
            switch (cmp.op()) {
                case EQ -> {
                    tightenLow(k, true);
                    tightenHigh(k, true);
                }
                case GT -> tightenLow(k, false);
                case GTE -> tightenLow(k, true);
                case LT -> tightenHigh(k, false);
                case LTE -> tightenHigh(k, true);
                default -> {
                    return false;
                }
            }
            return true;
        }

        private void tightenLow(IndexKey candidate, boolean inclusive) {
            if (lowKey == null) {
                lowKey = candidate;
                lowInclusive = inclusive;
                return;
            }
            int cmp = candidate.compareTo(lowKey);
            if (cmp > 0) {
                lowKey = candidate;
                lowInclusive = inclusive;
            } else if (cmp == 0 && !inclusive) {
                lowInclusive = false;
            }
        }

        private void tightenHigh(IndexKey candidate, boolean inclusive) {
            if (highKey == null) {
                highKey = candidate;
                highInclusive = inclusive;
                return;
            }
            int cmp = candidate.compareTo(highKey);
            if (cmp < 0) {
                highKey = candidate;
                highInclusive = inclusive;
            } else if (cmp == 0 && !inclusive) {
                highInclusive = false;
            }
        }

        private IndexRange build() {
            return new IndexRange(lowKey, lowInclusive, highKey, highInclusive);
        }
    }
}
