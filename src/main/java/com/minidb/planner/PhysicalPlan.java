package com.minidb.planner;

import com.minidb.catalog.Schema;
import com.minidb.catalog.TableInfo;
import com.minidb.index.IndexInfo;
import com.minidb.index.IndexRange;

import java.util.List;
import java.util.Objects;

/**
 * Sealed physical query plan hierarchy consumed by the execution engine.
 */
public sealed interface PhysicalPlan
        permits PhysicalPlan.CreateTablePlan,
        PhysicalPlan.CreateIndexPlan,
        PhysicalPlan.InsertPlan,
        PhysicalPlan.SeqScanPlan,
        PhysicalPlan.IndexScanPlan,
        PhysicalPlan.FilterPlan,
        PhysicalPlan.ProjectPlan,
        PhysicalPlan.UpdatePlan,
        PhysicalPlan.DeletePlan,
        PhysicalPlan.BeginTxPlan,
        PhysicalPlan.CommitTxPlan,
        PhysicalPlan.RollbackTxPlan,
        PhysicalPlan.SavepointPlan,
        PhysicalPlan.RollbackToSavepointPlan,
        PhysicalPlan.ReleaseSavepointPlan {

    record CreateTablePlan(String tableName, Schema schema) implements PhysicalPlan {
    }

    record CreateIndexPlan(String indexName, TableInfo table, int columnIndex) implements PhysicalPlan {
        public CreateIndexPlan {
            Objects.requireNonNull(indexName, "indexName must not be null");
            Objects.requireNonNull(table, "table must not be null");
            if (columnIndex < 0) {
                throw new IllegalArgumentException("columnIndex must be >= 0");
            }
        }
    }

    record InsertPlan(TableInfo table, List<List<BoundExpression>> rows) implements PhysicalPlan {
        public InsertPlan {
            rows = rows.stream().map(List::copyOf).toList();
        }
    }

    record SeqScanPlan(TableInfo table) implements PhysicalPlan {
    }

    record IndexScanPlan(TableInfo table, IndexInfo index, IndexRange range) implements PhysicalPlan {
        public IndexScanPlan {
            Objects.requireNonNull(table, "table must not be null");
            Objects.requireNonNull(index, "index must not be null");
            Objects.requireNonNull(range, "range must not be null");
        }
    }

    record FilterPlan(PhysicalPlan child, BoundExpression predicate) implements PhysicalPlan {
    }

    record ProjectPlan(
            PhysicalPlan child,
            Schema outputSchema,
            List<BoundExpression> projections
    ) implements PhysicalPlan {
        public ProjectPlan {
            projections = List.copyOf(projections);
        }
    }

    record UpdatePlan(
            TableInfo table,
            PhysicalPlan child,
            List<LogicalPlan.BoundAssignment> assignments
    ) implements PhysicalPlan {
        public UpdatePlan {
            assignments = List.copyOf(assignments);
        }
    }

    record DeletePlan(TableInfo table, PhysicalPlan child) implements PhysicalPlan {
    }

    record BeginTxPlan() implements PhysicalPlan {
    }

    record CommitTxPlan() implements PhysicalPlan {
    }

    record RollbackTxPlan() implements PhysicalPlan {
    }

    record SavepointPlan(String name) implements PhysicalPlan {
        public SavepointPlan {
            Objects.requireNonNull(name, "name must not be null");
        }
    }

    record RollbackToSavepointPlan(String name) implements PhysicalPlan {
        public RollbackToSavepointPlan {
            Objects.requireNonNull(name, "name must not be null");
        }
    }

    record ReleaseSavepointPlan(String name) implements PhysicalPlan {
        public ReleaseSavepointPlan {
            Objects.requireNonNull(name, "name must not be null");
        }
    }
}
