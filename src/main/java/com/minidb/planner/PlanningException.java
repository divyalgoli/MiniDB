package com.minidb.planner;

/**
 * Thrown during semantic binding or query planning (e.g., unknown table/column,
 * type mismatch, untyped NULL, or invalid assignment).
 */
public class PlanningException extends RuntimeException {

    public PlanningException(String message) {
        super(message);
    }

    public PlanningException(String message, Throwable cause) {
        super(message, cause);
    }
}
