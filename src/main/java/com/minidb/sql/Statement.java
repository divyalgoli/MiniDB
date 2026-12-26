package com.minidb.sql;

import java.util.List;
import java.util.Objects;

/**
 * Sealed AST hierarchy for top-level SQL statements, independent of catalog/storage types.
 */
public sealed interface Statement
        permits Statement.CreateTableStmt,
        Statement.CreateIndexStmt,
        Statement.InsertStmt,
        Statement.SelectStmt,
        Statement.UpdateStmt,
        Statement.DeleteStmt,
        Statement.BeginStmt,
        Statement.CommitStmt,
        Statement.RollbackStmt,
        Statement.SavepointStmt,
        Statement.RollbackToSavepointStmt,
        Statement.ReleaseSavepointStmt {

    record ColumnDef(String name, SqlType type, Integer varcharLength, boolean nullable) {
        public ColumnDef {
            Objects.requireNonNull(name, "name must not be null");
            Objects.requireNonNull(type, "type must not be null");
        }
    }

    record Assignment(String columnName, Expression value) {
        public Assignment {
            Objects.requireNonNull(columnName, "columnName must not be null");
            Objects.requireNonNull(value, "value must not be null");
        }
    }

    record CreateTableStmt(String tableName, List<ColumnDef> columns) implements Statement {
        public CreateTableStmt {
            Objects.requireNonNull(tableName, "tableName must not be null");
            columns = List.copyOf(columns);
        }
    }

    record CreateIndexStmt(String indexName, String tableName, String columnName) implements Statement {
        public CreateIndexStmt {
            Objects.requireNonNull(indexName, "indexName must not be null");
            Objects.requireNonNull(tableName, "tableName must not be null");
            Objects.requireNonNull(columnName, "columnName must not be null");
        }
    }

    record InsertStmt(String tableName, List<String> columnNames, List<List<Expression>> rows) implements Statement {
        public InsertStmt {
            Objects.requireNonNull(tableName, "tableName must not be null");
            columnNames = List.copyOf(columnNames);
            rows = rows.stream().map(List::copyOf).toList();
        }
    }

    record SelectStmt(
            boolean selectAll,
            List<Expression> projections,
            String tableName,
            Expression whereClause
    ) implements Statement {
        public SelectStmt {
            projections = List.copyOf(projections);
            Objects.requireNonNull(tableName, "tableName must not be null");
        }
    }

    record UpdateStmt(String tableName, List<Assignment> assignments, Expression whereClause) implements Statement {
        public UpdateStmt {
            Objects.requireNonNull(tableName, "tableName must not be null");
            assignments = List.copyOf(assignments);
        }
    }

    record DeleteStmt(String tableName, Expression whereClause) implements Statement {
        public DeleteStmt {
            Objects.requireNonNull(tableName, "tableName must not be null");
        }
    }

    record BeginStmt() implements Statement {
    }

    record CommitStmt() implements Statement {
    }

    record RollbackStmt() implements Statement {
    }

    record SavepointStmt(String name) implements Statement {
        public SavepointStmt {
            Objects.requireNonNull(name, "name must not be null");
        }
    }

    record RollbackToSavepointStmt(String name) implements Statement {
        public RollbackToSavepointStmt {
            Objects.requireNonNull(name, "name must not be null");
        }
    }

    record ReleaseSavepointStmt(String name) implements Statement {
        public ReleaseSavepointStmt {
            Objects.requireNonNull(name, "name must not be null");
        }
    }
}
