package com.minidb.planner;

import com.minidb.catalog.Schema;
import com.minidb.catalog.TableInfo;

import java.util.List;
import java.util.Objects;

/**
 * Sealed logical query plan hierarchy separating binding/validation from physical operator choice.
 */
public sealed interface LogicalPlan
        permits LogicalPlan.LogicalCreateTable,
        LogicalPlan.LogicalInsert,
        LogicalPlan.LogicalSeqScan,
        LogicalPlan.LogicalFilter,
        LogicalPlan.LogicalProject,
        LogicalPlan.LogicalUpdate,
        LogicalPlan.LogicalDelete {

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

    record LogicalInsert(TableInfo table, List<List<BoundExpression>> rows) implements LogicalPlan {
        public LogicalInsert {
            rows = rows.stream().map(List::copyOf).toList();
        }
    }

    record LogicalSeqScan(TableInfo table) implements LogicalPlan {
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
}
