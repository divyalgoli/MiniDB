package com.minidb.sql;

/**
 * Thrown when SQL lexing or parsing fails due to invalid syntax or characters.
 */
public class SqlParseException extends RuntimeException {

    public SqlParseException(String message) {
        super(message);
    }

    public SqlParseException(String message, int line, int column) {
        super(message + " at line " + line + ", column " + column);
    }
}
