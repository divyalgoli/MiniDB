package com.minidb.sql;

/**
 * Single lexical token produced by {@link Tokenizer}.
 *
 * @param type   token category
 * @param lexeme raw source text (unescaped contents for string literals)
 * @param line   1-based line number
 * @param column 1-based column number
 */
public record Token(TokenType type, String lexeme, int line, int column) {
}
