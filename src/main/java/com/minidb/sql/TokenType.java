package com.minidb.sql;

/**
 * Lexical token categories for the MiniDB SQL subset.
 */
public enum TokenType {
    // Keywords
    CREATE,
    TABLE,
    INDEX,
    ON,
    INSERT,
    INTO,
    VALUES,
    SELECT,
    FROM,
    WHERE,
    UPDATE,
    SET,
    DELETE,
    AND,
    OR,
    NOT,
    IS,
    NULL,
    TRUE,
    FALSE,
    INT,
    INTEGER,
    BIGINT,
    DOUBLE,
    BOOLEAN,
    BOOL,
    VARCHAR,
    BEGIN,
    COMMIT,
    ROLLBACK,
    SAVEPOINT,
    RELEASE,
    TO,

    // Identifiers and literals
    IDENT,
    INTEGER_LITERAL,
    DOUBLE_LITERAL,
    STRING_LITERAL,

    // Operators and punctuation
    EQ,
    NEQ,
    LT,
    LTE,
    GT,
    GTE,
    PLUS,
    MINUS,
    STAR,
    SLASH,
    LPAREN,
    RPAREN,
    COMMA,
    SEMICOLON,

    EOF
}
