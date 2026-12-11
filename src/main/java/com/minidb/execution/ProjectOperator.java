package com.minidb.execution;

import com.minidb.catalog.Schema;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;
import com.minidb.planner.BoundExpression;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Volcano projection operator evaluating output expressions against each input row.
 */
public final class ProjectOperator implements Operator {

    private final Operator child;
    private final Schema outputSchema;
    private final List<BoundExpression> projections;

    public ProjectOperator(Operator child, Schema outputSchema, List<BoundExpression> projections) {
        this.child = Objects.requireNonNull(child, "child must not be null");
        this.outputSchema = Objects.requireNonNull(outputSchema, "outputSchema must not be null");
        this.projections = List.copyOf(Objects.requireNonNull(projections, "projections must not be null"));
    }

    @Override
    public void open() throws IOException {
        child.open();
    }

    @Override
    public OperatorRow next() throws IOException {
        OperatorRow row = child.next();
        if (row == null) {
            return null;
        }
        List<Value> values = new ArrayList<>(projections.size());
        for (BoundExpression expr : projections) {
            values.add(ExpressionEvaluator.evaluate(expr, row.tuple()));
        }
        try {
            return new OperatorRow(null, new Tuple(outputSchema, values));
        } catch (IllegalArgumentException ex) {
            throw new ExecutionException("Projected tuple violates output schema: " + ex.getMessage(), ex);
        }
    }

    @Override
    public void close() throws IOException {
        child.close();
    }
}
