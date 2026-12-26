package com.minidb.sql;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Single-pass SQL lexer supporting keywords, identifiers, numeric/string literals, operators,
 * and {@code --} single-line comments with 1-based line and column diagnostics.
 */
public final class Tokenizer {

    private static final Map<String, TokenType> KEYWORDS = Map.ofEntries(
            Map.entry("CREATE", TokenType.CREATE),
            Map.entry("TABLE", TokenType.TABLE),
            Map.entry("INDEX", TokenType.INDEX),
            Map.entry("ON", TokenType.ON),
            Map.entry("INSERT", TokenType.INSERT),
            Map.entry("INTO", TokenType.INTO),
            Map.entry("VALUES", TokenType.VALUES),
            Map.entry("SELECT", TokenType.SELECT),
            Map.entry("FROM", TokenType.FROM),
            Map.entry("WHERE", TokenType.WHERE),
            Map.entry("UPDATE", TokenType.UPDATE),
            Map.entry("SET", TokenType.SET),
            Map.entry("DELETE", TokenType.DELETE),
            Map.entry("AND", TokenType.AND),
            Map.entry("OR", TokenType.OR),
            Map.entry("NOT", TokenType.NOT),
            Map.entry("IS", TokenType.IS),
            Map.entry("NULL", TokenType.NULL),
            Map.entry("TRUE", TokenType.TRUE),
            Map.entry("FALSE", TokenType.FALSE),
            Map.entry("INT", TokenType.INT),
            Map.entry("INTEGER", TokenType.INTEGER),
            Map.entry("BIGINT", TokenType.BIGINT),
            Map.entry("DOUBLE", TokenType.DOUBLE),
            Map.entry("BOOLEAN", TokenType.BOOLEAN),
            Map.entry("BOOL", TokenType.BOOL),
            Map.entry("VARCHAR", TokenType.VARCHAR),
            Map.entry("BEGIN", TokenType.BEGIN),
            Map.entry("COMMIT", TokenType.COMMIT),
            Map.entry("ROLLBACK", TokenType.ROLLBACK),
            Map.entry("SAVEPOINT", TokenType.SAVEPOINT),
            Map.entry("RELEASE", TokenType.RELEASE),
            Map.entry("TO", TokenType.TO)
    );

    private final String input;
    private int index = 0;
    private int line = 1;
    private int column = 1;

    private Tokenizer(String input) {
        this.input = Objects.requireNonNull(input, "sql input must not be null");
    }

    public static List<Token> tokenize(String sql) {
        return new Tokenizer(sql).scanAll();
    }

    private List<Token> scanAll() {
        List<Token> tokens = new ArrayList<>();
        while (index < input.length()) {
            skipWhitespaceAndComments();
            if (index >= input.length()) {
                break;
            }
            tokens.add(nextToken());
        }
        tokens.add(new Token(TokenType.EOF, "", line, column));
        return tokens;
    }

    private void skipWhitespaceAndComments() {
        while (index < input.length()) {
            char c = input.charAt(index);
            if (Character.isWhitespace(c)) {
                advance();
            } else if (c == '-' && peekNext() == '-') {
                // Skip '--' single-line comment until newline or EOF.
                advance();
                advance();
                while (index < input.length() && input.charAt(index) != '\n') {
                    advance();
                }
            } else {
                break;
            }
        }
    }

    private Token nextToken() {
        int startLine = line;
        int startCol = column;
        char c = input.charAt(index);

        if (isIdentStart(c)) {
            return scanIdentifierOrKeyword(startLine, startCol);
        }
        if (isDigit(c)) {
            return scanNumber(startLine, startCol);
        }
        if (c == '\'') {
            return scanStringLiteral(startLine, startCol);
        }

        switch (c) {
            case '=' -> {
                advance();
                return new Token(TokenType.EQ, "=", startLine, startCol);
            }
            case '!' -> {
                if (peekNext() == '=') {
                    advance();
                    advance();
                    return new Token(TokenType.NEQ, "!=", startLine, startCol);
                }
                throw new SqlParseException("Unexpected character '!'", startLine, startCol);
            }
            case '<' -> {
                advance();
                if (peek() == '=') {
                    advance();
                    return new Token(TokenType.LTE, "<=", startLine, startCol);
                }
                if (peek() == '>') {
                    advance();
                    return new Token(TokenType.NEQ, "<>", startLine, startCol);
                }
                return new Token(TokenType.LT, "<", startLine, startCol);
            }
            case '>' -> {
                advance();
                if (peek() == '=') {
                    advance();
                    return new Token(TokenType.GTE, ">=", startLine, startCol);
                }
                return new Token(TokenType.GT, ">", startLine, startCol);
            }
            case '+' -> {
                advance();
                return new Token(TokenType.PLUS, "+", startLine, startCol);
            }
            case '-' -> {
                advance();
                return new Token(TokenType.MINUS, "-", startLine, startCol);
            }
            case '*' -> {
                advance();
                return new Token(TokenType.STAR, "*", startLine, startCol);
            }
            case '/' -> {
                advance();
                return new Token(TokenType.SLASH, "/", startLine, startCol);
            }
            case '(' -> {
                advance();
                return new Token(TokenType.LPAREN, "(", startLine, startCol);
            }
            case ')' -> {
                advance();
                return new Token(TokenType.RPAREN, ")", startLine, startCol);
            }
            case ',' -> {
                advance();
                return new Token(TokenType.COMMA, ",", startLine, startCol);
            }
            case ';' -> {
                advance();
                return new Token(TokenType.SEMICOLON, ";", startLine, startCol);
            }
            default -> throw new SqlParseException("Unexpected character '" + c + "'", startLine, startCol);
        }
    }

    private Token scanIdentifierOrKeyword(int startLine, int startCol) {
        int startIdx = index;
        while (index < input.length() && isIdentPart(input.charAt(index))) {
            advance();
        }
        String lexeme = input.substring(startIdx, index);
        TokenType keyword = KEYWORDS.get(lexeme.toUpperCase(Locale.ROOT));
        return new Token(keyword != null ? keyword : TokenType.IDENT, lexeme, startLine, startCol);
    }

    private Token scanNumber(int startLine, int startCol) {
        int startIdx = index;
        while (index < input.length() && isDigit(input.charAt(index))) {
            advance();
        }
        if (peek() == '.') {
            if (!isDigit(peekNext())) {
                throw new SqlParseException("Malformed floating-point literal", startLine, startCol);
            }
            advance(); // '.'
            while (index < input.length() && isDigit(input.charAt(index))) {
                advance();
            }
            return new Token(TokenType.DOUBLE_LITERAL, input.substring(startIdx, index), startLine, startCol);
        }
        return new Token(TokenType.INTEGER_LITERAL, input.substring(startIdx, index), startLine, startCol);
    }

    private Token scanStringLiteral(int startLine, int startCol) {
        advance(); // opening quote
        StringBuilder sb = new StringBuilder();
        while (index < input.length()) {
            char c = input.charAt(index);
            if (c == '\'') {
                advance();
                if (peek() == '\'') {
                    // SQL-escaped single quote ''
                    advance();
                    sb.append('\'');
                    continue;
                }
                return new Token(TokenType.STRING_LITERAL, sb.toString(), startLine, startCol);
            }
            sb.append(c);
            advance();
        }
        throw new SqlParseException("Unterminated string literal", startLine, startCol);
    }

    private char peek() {
        return index < input.length() ? input.charAt(index) : '\0';
    }

    private char peekNext() {
        return (index + 1) < input.length() ? input.charAt(index + 1) : '\0';
    }

    private void advance() {
        char c = input.charAt(index++);
        if (c == '\n') {
            line++;
            column = 1;
        } else {
            column++;
        }
    }

    private static boolean isIdentStart(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
    }

    private static boolean isIdentPart(char c) {
        return isIdentStart(c) || isDigit(c);
    }

    private static boolean isDigit(char c) {
        return c >= '0' && c <= '9';
    }
}
