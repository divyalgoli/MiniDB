package com.minidb.planner;

import com.minidb.catalog.DataType;
import com.minidb.catalog.Value;
import com.minidb.sql.Expression;

import java.util.Objects;

/**
 * Type-checked, column-index-bound expression tree produced by {@link Planner}.
 */
public sealed interface BoundExpression
        permits BoundExpression.BoundLiteral,
        BoundExpression.BoundUntypedNull,
        BoundExpression.BoundColumnRef,
        BoundExpression.BoundUnary,
        BoundExpression.BoundBinary,
        BoundExpression.BoundIsNull,
        BoundExpression.BoundCast {

    /**
     * Resolved {@link DataType}, or {@code null} only for {@link BoundUntypedNull}.
     */
    DataType type();

    boolean nullable();

    record BoundLiteral(Value value) implements BoundExpression {
        public BoundLiteral {
            Objects.requireNonNull(value, "value must not be null");
        }

        @Override
        public DataType type() {
            return value.getType();
        }

        @Override
        public boolean nullable() {
            return value.isNull();
        }
    }

    record BoundUntypedNull() implements BoundExpression {
        @Override
        public DataType type() {
            return null;
        }

        @Override
        public boolean nullable() {
            return true;
        }
    }

    record BoundColumnRef(
            int columnIndex,
            String columnName,
            DataType type,
            int maxLength,
            boolean nullable
    ) implements BoundExpression {
        public BoundColumnRef {
            if (columnIndex < 0) {
                throw new IllegalArgumentException("columnIndex must be >= 0");
            }
            Objects.requireNonNull(columnName, "columnName must not be null");
            Objects.requireNonNull(type, "type must not be null");
        }
    }

    record BoundUnary(
            Expression.UnaryOp op,
            BoundExpression operand,
            DataType type,
            boolean nullable
    ) implements BoundExpression {
        public BoundUnary {
            Objects.requireNonNull(op, "op must not be null");
            Objects.requireNonNull(operand, "operand must not be null");
            Objects.requireNonNull(type, "type must not be null");
        }
    }

    record BoundBinary(
            Expression.BinaryOp op,
            BoundExpression left,
            BoundExpression right,
            DataType type,
            DataType comparisonType,
            boolean nullable
    ) implements BoundExpression {
        public BoundBinary {
            Objects.requireNonNull(op, "op must not be null");
            Objects.requireNonNull(left, "left must not be null");
            Objects.requireNonNull(right, "right must not be null");
            Objects.requireNonNull(type, "type must not be null");
            Objects.requireNonNull(comparisonType, "comparisonType must not be null");
        }
    }

    record BoundIsNull(BoundExpression operand, boolean negated) implements BoundExpression {
        public BoundIsNull {
            Objects.requireNonNull(operand, "operand must not be null");
        }

        @Override
        public DataType type() {
            return DataType.BOOLEAN;
        }

        @Override
        public boolean nullable() {
            return false;
        }
    }

    record BoundCast(BoundExpression inner, DataType type) implements BoundExpression {
        public BoundCast {
            Objects.requireNonNull(inner, "inner must not be null");
            Objects.requireNonNull(type, "type must not be null");
        }

        @Override
        public boolean nullable() {
            return inner.nullable();
        }
    }
}
