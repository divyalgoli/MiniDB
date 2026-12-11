package com.minidb.planner;

import com.minidb.catalog.Schema;
import com.minidb.catalog.TableInfo;

import java.util.List;

/**
 * Sealed physical query plan hierarchy consumed by the execution engine.
 */
public sealed interface PhysicalPlan
        permits PhysicalPlan.CreateTablePlan,
        PhysicalPlan.InsertPlan,
        PhysicalPlan.SeqScanPlan,
        PhysicalPlan.FilterPlan,
        PhysicalPlan.ProjectPlan,
        PhysicalPlan.UpdatePlan,
        PhysicalPlan.DeletePlan {

    record CreateTablePlan(String tableName, Schema schema) implements PhysicalPlan {
    }

    record InsertPlan(TableInfo table, List<List<BoundExpression>> rows) implements PhysicalPlan {
        public InsertPlan {
            rows = rows.stream().map(List::copyOf).toList();
        }
    }

    record SeqScanPlan(TableInfo table) implements PhysicalPlan {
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
}
