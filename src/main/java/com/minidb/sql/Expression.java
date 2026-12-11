package com.minidb.sql;

import java.util.Objects;

/**
 * Sealed AST hierarchy for SQL expressions, independent of catalog/storage types.
 */
public sealed interface Expression
        permits Expression.LiteralExpr,
        Expression.ColumnRefExpr,
        Expression.UnaryExpr,
        Expression.BinaryExpr,
        Expression.IsNullExpr {

    enum LiteralKind {
        INTEGER,
        DOUBLE,
        STRING,
        BOOLEAN,
        NULL
    }

    enum UnaryOp {
        POS,
        NEG,
        NOT
    }

    enum BinaryOp {
        ADD,
        SUB,
        MUL,
        DIV,
        EQ,
        NEQ,
        LT,
        LTE,
        GT,
        GTE,
        AND,
        OR
    }

    record LiteralExpr(LiteralKind kind, String rawValue) implements Expression {
        public LiteralExpr {
            Objects.requireNonNull(kind, "kind must not be null");
            Objects.requireNonNull(rawValue, "rawValue must not be null");
        }
    }

    record ColumnRefExpr(String columnName) implements Expression {
        public ColumnRefExpr {
            Objects.requireNonNull(columnName, "columnName must not be null");
        }
    }

    record UnaryExpr(UnaryOp op, Expression operand) implements Expression {
        public UnaryExpr {
            Objects.requireNonNull(op, "op must not be null");
            Objects.requireNonNull(operand, "operand must not be null");
        }
    }

    record BinaryExpr(BinaryOp op, Expression left, Expression right) implements Expression {
        public BinaryExpr {
            Objects.requireNonNull(op, "op must not be null");
            Objects.requireNonNull(left, "left must not be null");
            Objects.requireNonNull(right, "right must not be null");
        }
    }

    record IsNullExpr(Expression operand, boolean negated) implements Expression {
        public IsNullExpr {
            Objects.requireNonNull(operand, "operand must not be null");
        }
    }
}
