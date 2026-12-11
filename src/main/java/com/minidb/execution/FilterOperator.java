package com.minidb.execution;

import com.minidb.catalog.Value;
import com.minidb.planner.BoundExpression;

import java.io.IOException;
import java.util.Objects;

/**
 * Volcano filter operator passing rows for which the predicate evaluates to non-null {@code TRUE}.
 */
public final class FilterOperator implements Operator {

    private final Operator child;
    private final BoundExpression predicate;

    public FilterOperator(Operator child, BoundExpression predicate) {
        this.child = Objects.requireNonNull(child, "child must not be null");
        this.predicate = Objects.requireNonNull(predicate, "predicate must not be null");
    }

    @Override
    public void open() throws IOException {
        child.open();
    }

    @Override
    public OperatorRow next() throws IOException {
        while (true) {
            OperatorRow row = child.next();
            if (row == null) {
                return null;
            }
            Value result = ExpressionEvaluator.evaluate(predicate, row.tuple());
            if (!result.isNull() && result.asBoolean()) {
                return row;
            }
        }
    }

    @Override
    public void close() throws IOException {
        child.close();
    }
}
