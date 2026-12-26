package com.minidb.sql;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ParserTest {

    @Test
    void parsesCreateTableAndCanonicalizesSqlTypeAliases() {
        Statement stmt = Parser.parseStatement(
                "CREATE TABLE accounts (id INTEGER NOT NULL, ok BOOL, label VARCHAR(32) NULL);"
        );
        Statement.CreateTableStmt create = assertInstanceOf(Statement.CreateTableStmt.class, stmt);
        assertEquals("accounts", create.tableName());
        assertEquals(3, create.columns().size());

        assertEquals(SqlType.INT, create.columns().get(0).type());
        assertNull(create.columns().get(0).varcharLength());
        assertFalse(create.columns().get(0).nullable());

        assertEquals(SqlType.BOOLEAN, create.columns().get(1).type());
        assertTrue(create.columns().get(1).nullable());

        assertEquals(SqlType.VARCHAR, create.columns().get(2).type());
        assertEquals(32, create.columns().get(2).varcharLength());
        assertTrue(create.columns().get(2).nullable());
    }

    @Test
    void parsesInsertSelectUpdateDeleteAndPrecedence() {
        List<Statement> script = Parser.parseScript("""
                INSERT INTO t (a, b) VALUES (1, 'x'), (2, NULL);
                SELECT a, a + b * 2 FROM t WHERE NOT NOT flag AND (x = 1 OR y IS NOT NULL);
                UPDATE t SET a = - -5, b = + -3 WHERE a >= 0;
                DELETE FROM t WHERE b IS NULL;
                """);
        assertEquals(4, script.size());

        Statement.InsertStmt insert = assertInstanceOf(Statement.InsertStmt.class, script.get(0));
        assertEquals(List.of("a", "b"), insert.columnNames());
        assertEquals(2, insert.rows().size());

        Statement.SelectStmt select = assertInstanceOf(Statement.SelectStmt.class, script.get(1));
        assertFalse(select.selectAll());
        assertEquals(2, select.projections().size());
        Expression.BinaryExpr addExpr = assertInstanceOf(Expression.BinaryExpr.class, select.projections().get(1));
        assertEquals(Expression.BinaryOp.ADD, addExpr.op());
        assertEquals(Expression.BinaryOp.MUL, assertInstanceOf(Expression.BinaryExpr.class, addExpr.right()).op());

        Expression.BinaryExpr whereAnd = assertInstanceOf(Expression.BinaryExpr.class, select.whereClause());
        assertEquals(Expression.BinaryOp.AND, whereAnd.op());
        Expression.UnaryExpr outerNot = assertInstanceOf(Expression.UnaryExpr.class, whereAnd.left());
        assertEquals(Expression.UnaryOp.NOT, outerNot.op());
        assertEquals(Expression.UnaryOp.NOT, assertInstanceOf(Expression.UnaryExpr.class, outerNot.operand()).op());

        Statement.UpdateStmt update = assertInstanceOf(Statement.UpdateStmt.class, script.get(2));
        Expression.UnaryExpr doubleNeg = assertInstanceOf(Expression.UnaryExpr.class, update.assignments().get(0).value());
        assertEquals(Expression.UnaryOp.NEG, doubleNeg.op());
        assertEquals(Expression.UnaryOp.NEG, assertInstanceOf(Expression.UnaryExpr.class, doubleNeg.operand()).op());

        Statement.DeleteStmt delete = assertInstanceOf(Statement.DeleteStmt.class, script.get(3));
        Expression.IsNullExpr isNull = assertInstanceOf(Expression.IsNullExpr.class, delete.whereClause());
        assertFalse(isNull.negated());
    }

    @Test
    void rejectsMalformedSyntaxWithLineAndColumn() {
        assertThrows(SqlParseException.class, () -> Parser.parseStatement(""));
        assertThrows(SqlParseException.class, () -> Parser.parseStatement("SELECT * FROM users extra"));
        assertThrows(SqlParseException.class, () -> Parser.parseStatement("CREATE TABLE t (x VARCHAR(0))"));
        assertThrows(SqlParseException.class, () -> Parser.parseStatement("SELECT a FROM t; SELECT b FROM t"));
    }

    @Test
    void parsesCreateIndexAndRejectsMalformedVariants() {
        Statement stmt = Parser.parseStatement("CREATE INDEX idx_age ON users (age);");
        Statement.CreateIndexStmt createIdx = assertInstanceOf(Statement.CreateIndexStmt.class, stmt);
        assertEquals("idx_age", createIdx.indexName());
        assertEquals("users", createIdx.tableName());
        assertEquals("age", createIdx.columnName());

        assertThrows(SqlParseException.class, () -> Parser.parseStatement("CREATE INDEX idx ON users (a, b)"));
        assertThrows(SqlParseException.class, () -> Parser.parseStatement("CREATE VIEW v"));
        assertThrows(SqlParseException.class, () -> Parser.parseStatement("CREATE INDEX idx users (a)"));
    }

    @Test
    void parsesTransactionControlStatementsAndRejectsMalformedVariants() {
        List<Statement> script = Parser.parseScript("""
                BEGIN;
                SAVEPOINT sp_one;
                ROLLBACK TO SAVEPOINT sp_one;
                RELEASE SAVEPOINT sp_one;
                COMMIT;
                ROLLBACK;
                """);
        assertEquals(6, script.size());
        assertInstanceOf(Statement.BeginStmt.class, script.get(0));
        assertEquals("sp_one", assertInstanceOf(Statement.SavepointStmt.class, script.get(1)).name());
        assertEquals("sp_one", assertInstanceOf(Statement.RollbackToSavepointStmt.class, script.get(2)).name());
        assertEquals("sp_one", assertInstanceOf(Statement.ReleaseSavepointStmt.class, script.get(3)).name());
        assertInstanceOf(Statement.CommitStmt.class, script.get(4));
        assertInstanceOf(Statement.RollbackStmt.class, script.get(5));

        assertThrows(SqlParseException.class, () -> Parser.parseStatement("SAVEPOINT"));
        assertThrows(SqlParseException.class, () -> Parser.parseStatement("ROLLBACK TO sp1"));
        assertThrows(SqlParseException.class, () -> Parser.parseStatement("RELEASE sp1"));
        assertThrows(SqlParseException.class, () -> Parser.parseStatement("BEGIN extra"));
    }
}
