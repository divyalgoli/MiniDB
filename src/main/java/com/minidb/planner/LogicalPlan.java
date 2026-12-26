package com.minidb.planner;

import com.minidb.catalog.Schema;
import com.minidb.catalog.TableInfo;
import com.minidb.index.IndexInfo;
import com.minidb.index.IndexRange;

import java.util.List;
import java.util.Objects;

/**
 * Sealed logical query plan hierarchy separating binding/validation from physical operator choice.
 */
public sealed interface LogicalPlan
        permits LogicalPlan.LogicalCreateTable,
        LogicalPlan.LogicalCreateIndex,
        LogicalPlan.LogicalInsert,
        LogicalPlan.LogicalSeqScan,
        LogicalPlan.LogicalIndexScan,
        LogicalPlan.LogicalFilter,
        LogicalPlan.LogicalProject,
        LogicalPlan.LogicalUpdate,
        LogicalPlan.LogicalDelete,
        LogicalPlan.LogicalBeginTx,
        LogicalPlan.LogicalCommitTx,
        LogicalPlan.LogicalRollbackTx,
        LogicalPlan.LogicalSavepoint,
        LogicalPlan.LogicalRollbackToSavepoint,
        LogicalPlan.LogicalReleaseSavepoint {

    record BoundAssignment(int columnIndex, BoundExpression value) {
        public BoundAssignment {
            if (columnIndex < 0) {
                throw new IllegalArgumentException("columnIndex must be >= 0");
            }
            Objects.requireNonNull(value, "value must not be null");
        }
    }

    record LogicalCreateTable(String tableName, Schema schema) implements LogicalPlan {
    }

    record LogicalCreateIndex(String indexName, TableInfo table, int columnIndex) implements LogicalPlan {
        public LogicalCreateIndex {
            Objects.requireNonNull(indexName, "indexName must not be null");
            Objects.requireNonNull(table, "table must not be null");
            if (columnIndex < 0) {
                throw new IllegalArgumentException("columnIndex must be >= 0");
            }
        }
    }

    record LogicalInsert(TableInfo table, List<List<BoundExpression>> rows) implements LogicalPlan {
        public LogicalInsert {
            rows = rows.stream().map(List::copyOf).toList();
        }
    }

    record LogicalSeqScan(TableInfo table) implements LogicalPlan {
    }

    record LogicalIndexScan(TableInfo table, IndexInfo index, IndexRange range) implements LogicalPlan {
        public LogicalIndexScan {
            Objects.requireNonNull(table, "table must not be null");
            Objects.requireNonNull(index, "index must not be null");
            Objects.requireNonNull(range, "range must not be null");
        }
    }

    record LogicalFilter(LogicalPlan child, BoundExpression predicate) implements LogicalPlan {
    }

    record LogicalProject(
            LogicalPlan child,
            Schema outputSchema,
            List<BoundExpression> projections
    ) implements LogicalPlan {
        public LogicalProject {
            projections = List.copyOf(projections);
        }
    }

    record LogicalUpdate(
            TableInfo table,
            LogicalPlan child,
            List<BoundAssignment> assignments
    ) implements LogicalPlan {
        public LogicalUpdate {
            assignments = List.copyOf(assignments);
        }
    }

    record LogicalDelete(TableInfo table, LogicalPlan child) implements LogicalPlan {
    }

    record LogicalBeginTx() implements LogicalPlan {
    }

    record LogicalCommitTx() implements LogicalPlan {
    }

    record LogicalRollbackTx() implements LogicalPlan {
    }

    record LogicalSavepoint(String name) implements LogicalPlan {
        public LogicalSavepoint {
            Objects.requireNonNull(name, "name must not be null");
        }
    }

    record LogicalRollbackToSavepoint(String name) implements LogicalPlan {
        public LogicalRollbackToSavepoint {
            Objects.requireNonNull(name, "name must not be null");
        }
    }

    record LogicalReleaseSavepoint(String name) implements LogicalPlan {
        public LogicalReleaseSavepoint {
            Objects.requireNonNull(name, "name must not be null");
        }
    }
}
