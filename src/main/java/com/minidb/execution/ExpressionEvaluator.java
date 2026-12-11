package com.minidb.execution;

import com.minidb.catalog.DataType;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;
import com.minidb.planner.BoundExpression;
import com.minidb.sql.Expression;

/**
 * Evaluates {@link BoundExpression} trees against an optional {@link Tuple} using SQL
 * three-valued logic and checked integer arithmetic.
 */
public final class ExpressionEvaluator {

    private ExpressionEvaluator() {
    }

    public static Value evaluate(BoundExpression expr, Tuple row) {
        return switch (expr) {
            case BoundExpression.BoundLiteral(Value value) -> value;
            case BoundExpression.BoundUntypedNull ignored ->
                    throw new ExecutionException("Cannot evaluate untyped NULL expression");
            case BoundExpression.BoundColumnRef ref -> {
                if (row == null) {
                    throw new ExecutionException("Column '" + ref.columnName() + "' evaluated without a row");
                }
                yield row.getValue(ref.columnIndex());
            }
            case BoundExpression.BoundIsNull isNull -> {
                if (isNull.operand() instanceof BoundExpression.BoundUntypedNull) {
                    yield Value.ofBoolean(!isNull.negated());
                }
                Value val = evaluate(isNull.operand(), row);
                yield Value.ofBoolean(isNull.negated() ? !val.isNull() : val.isNull());
            }
            case BoundExpression.BoundCast cast -> evaluateCast(evaluate(cast.inner(), row), cast.type());
            case BoundExpression.BoundUnary unary -> evaluateUnary(unary, row);
            case BoundExpression.BoundBinary binary -> evaluateBinary(binary, row);
        };
    }

    private static Value evaluateCast(Value val, DataType targetType) {
        if (val.isNull()) {
            return Value.ofNull(targetType);
        }
        if (val.getType() == targetType) {
            return val;
        }
        return switch (targetType) {
            case BIGINT -> Value.ofBigInt(widenToLong(val));
            case DOUBLE -> Value.ofDouble(widenToDouble(val));
            default -> throw new ExecutionException("Unsupported cast from " + val.getType() + " to " + targetType);
        };
    }

    private static Value evaluateUnary(BoundExpression.BoundUnary unary, Tuple row) {
        Value val = evaluate(unary.operand(), row);
        if (val.isNull()) {
            return Value.ofNull(unary.type());
        }
        return switch (unary.op()) {
            case POS -> val;
            case NOT -> Value.ofBoolean(!val.asBoolean());
            case NEG -> switch (unary.type()) {
                case INT -> {
                    try {
                        yield Value.ofInt(Math.negateExact(val.asInt()));
                    } catch (ArithmeticException ex) {
                        throw new ExecutionException("INT overflow in unary negation", ex);
                    }
                }
                case BIGINT -> {
                    try {
                        yield Value.ofBigInt(Math.negateExact(val.asLong()));
                    } catch (ArithmeticException ex) {
                        throw new ExecutionException("BIGINT overflow in unary negation", ex);
                    }
                }
                case DOUBLE -> Value.ofDouble(-val.asDouble());
                default -> throw new ExecutionException("Unsupported unary '-' for type " + unary.type());
            };
        };
    }

    private static Value evaluateBinary(BoundExpression.BoundBinary binary, Tuple row) {
        Expression.BinaryOp op = binary.op();
        if (op == Expression.BinaryOp.AND) {
            return evaluateAnd(binary.left(), binary.right(), row);
        }
        if (op == Expression.BinaryOp.OR) {
            return evaluateOr(binary.left(), binary.right(), row);
        }

        Value left = evaluate(binary.left(), row);
        Value right = evaluate(binary.right(), row);
        if (left.isNull() || right.isNull()) {
            return Value.ofNull(binary.type());
        }

        if (op == Expression.BinaryOp.ADD || op == Expression.BinaryOp.SUB
                || op == Expression.BinaryOp.MUL || op == Expression.BinaryOp.DIV) {
            return evaluateArithmetic(op, left, right, binary.type());
        }
        return Value.ofBoolean(evaluateComparison(op, left, right, binary.comparisonType()));
    }

    private static Value evaluateAnd(BoundExpression leftExpr, BoundExpression rightExpr, Tuple row) {
        Value left = evaluate(leftExpr, row);
        if (!left.isNull() && !left.asBoolean()) {
            return Value.ofBoolean(false);
        }
        Value right = evaluate(rightExpr, row);
        if (!right.isNull() && !right.asBoolean()) {
            return Value.ofBoolean(false);
        }
        if (left.isNull() || right.isNull()) {
            return Value.ofNull(DataType.BOOLEAN);
        }
        return Value.ofBoolean(true);
    }

    private static Value evaluateOr(BoundExpression leftExpr, BoundExpression rightExpr, Tuple row) {
        Value left = evaluate(leftExpr, row);
        if (!left.isNull() && left.asBoolean()) {
            return Value.ofBoolean(true);
        }
        Value right = evaluate(rightExpr, row);
        if (!right.isNull() && right.asBoolean()) {
            return Value.ofBoolean(true);
        }
        if (left.isNull() || right.isNull()) {
            return Value.ofNull(DataType.BOOLEAN);
        }
        return Value.ofBoolean(false);
    }

    private static Value evaluateArithmetic(Expression.BinaryOp op, Value left, Value right, DataType resultType) {
        return switch (resultType) {
            case INT -> {
                int a = left.asInt();
                int b = right.asInt();
                try {
                    int res = switch (op) {
                        case ADD -> Math.addExact(a, b);
                        case SUB -> Math.subtractExact(a, b);
                        case MUL -> Math.multiplyExact(a, b);
                        case DIV -> {
                            if (b == 0) {
                                throw new ExecutionException("Division by zero");
                            }
                            if (a == Integer.MIN_VALUE && b == -1) {
                                throw new ExecutionException("INT overflow in division: Integer.MIN_VALUE / -1");
                            }
                            yield a / b;
                        }
                        default -> throw new IllegalStateException("Unexpected arithmetic op: " + op);
                    };
                    yield Value.ofInt(res);
                } catch (ArithmeticException ex) {
                    throw new ExecutionException("INT overflow in arithmetic operation " + op, ex);
                }
            }
            case BIGINT -> {
                long a = widenToLong(left);
                long b = widenToLong(right);
                try {
                    long res = switch (op) {
                        case ADD -> Math.addExact(a, b);
                        case SUB -> Math.subtractExact(a, b);
                        case MUL -> Math.multiplyExact(a, b);
                        case DIV -> {
                            if (b == 0L) {
                                throw new ExecutionException("Division by zero");
                            }
                            if (a == Long.MIN_VALUE && b == -1L) {
                                throw new ExecutionException("BIGINT overflow in division: Long.MIN_VALUE / -1");
                            }
                            yield a / b;
                        }
                        default -> throw new IllegalStateException("Unexpected arithmetic op: " + op);
                    };
                    yield Value.ofBigInt(res);
                } catch (ArithmeticException ex) {
                    throw new ExecutionException("BIGINT overflow in arithmetic operation " + op, ex);
                }
            }
            case DOUBLE -> {
                double a = widenToDouble(left);
                double b = widenToDouble(right);
                double res = switch (op) {
                    case ADD -> a + b;
                    case SUB -> a - b;
                    case MUL -> a * b;
                    case DIV -> {
                        if (b == 0.0) {
                            throw new ExecutionException("Division by zero");
                        }
                        yield a / b;
                    }
                    default -> throw new IllegalStateException("Unexpected arithmetic op: " + op);
                };
                yield Value.ofDouble(res);
            }
            default -> throw new ExecutionException("Unsupported arithmetic result type: " + resultType);
        };
    }

    private static boolean evaluateComparison(
            Expression.BinaryOp op,
            Value left,
            Value right,
            DataType comparisonType
    ) {
        if (comparisonType == DataType.DOUBLE) {
            double a = widenToDouble(left);
            double b = widenToDouble(right);
            return switch (op) {
                case EQ -> a == b;
                case NEQ -> a != b;
                case LT -> a < b;
                case LTE -> a <= b;
                case GT -> a > b;
                case GTE -> a >= b;
                default -> throw new IllegalStateException("Unexpected comparison op: " + op);
            };
        }

        int cmp = switch (comparisonType) {
            case INT -> Integer.compare(left.asInt(), right.asInt());
            case BIGINT -> Long.compare(widenToLong(left), widenToLong(right));
            case BOOLEAN -> Boolean.compare(left.asBoolean(), right.asBoolean());
            case VARCHAR -> left.asString().compareTo(right.asString());
            default -> throw new ExecutionException("Unsupported comparison type: " + comparisonType);
        };

        return switch (op) {
            case EQ -> cmp == 0;
            case NEQ -> cmp != 0;
            case LT -> cmp < 0;
            case LTE -> cmp <= 0;
            case GT -> cmp > 0;
            case GTE -> cmp >= 0;
            default -> throw new IllegalStateException("Unexpected comparison op: " + op);
        };
    }

    private static long widenToLong(Value val) {
        return switch (val.getType()) {
            case INT -> (long) val.asInt();
            case BIGINT -> val.asLong();
            default -> throw new ExecutionException("Cannot widen " + val.getType() + " to BIGINT");
        };
    }

    private static double widenToDouble(Value val) {
        return switch (val.getType()) {
            case INT -> (double) val.asInt();
            case BIGINT -> (double) val.asLong();
            case DOUBLE -> val.asDouble();
            default -> throw new ExecutionException("Cannot widen " + val.getType() + " to DOUBLE");
        };
    }
}
