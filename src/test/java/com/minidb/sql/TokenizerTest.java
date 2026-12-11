package com.minidb.sql;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TokenizerTest {

    @Test
    void tokenizesKeywordsIdentifiersLiteralsOperatorsAndComments() {
        String sql = """
                -- Header comment
                SELECT id, 'O''Reilly', 42, 3.14, 5 - 3, 5 - -3, a != b, c <> d
                FROM users -- trailing comment
                WHERE active = TRUE AND score <= 10.5;
                """;

        List<Token> tokens = Tokenizer.tokenize(sql);
        assertEquals(TokenType.SELECT, tokens.get(0).type());
        assertEquals(2, tokens.get(0).line());
        assertEquals(1, tokens.get(0).column());

        assertTrue(tokens.stream().anyMatch(t -> t.type() == TokenType.STRING_LITERAL && t.lexeme().equals("O'Reilly")));
        assertTrue(tokens.stream().anyMatch(t -> t.type() == TokenType.INTEGER_LITERAL && t.lexeme().equals("42")));
        assertTrue(tokens.stream().anyMatch(t -> t.type() == TokenType.DOUBLE_LITERAL && t.lexeme().equals("3.14")));
        assertTrue(tokens.stream().anyMatch(t -> t.type() == TokenType.NEQ && t.lexeme().equals("!=")));
        assertTrue(tokens.stream().anyMatch(t -> t.type() == TokenType.NEQ && t.lexeme().equals("<>")));
        assertTrue(tokens.stream().anyMatch(t -> t.type() == TokenType.MINUS));
        assertEquals(TokenType.EOF, tokens.getLast().type());
    }

    @Test
    void rejectsUnterminatedStringsMalformedNumbersAndUnexpectedChars() {
        SqlParseException unterminated = assertThrows(
                SqlParseException.class,
                () -> Tokenizer.tokenize("SELECT 'unterminated")
        );
        assertTrue(unterminated.getMessage().contains("line 1"));

        assertThrows(SqlParseException.class, () -> Tokenizer.tokenize("SELECT 12."));
        assertThrows(SqlParseException.class, () -> Tokenizer.tokenize("SELECT @x"));
        assertThrows(SqlParseException.class, () -> Tokenizer.tokenize("SELECT !x"));
    }

    @Test
    void tokenizesIndexAndOnKeywords() {
        List<Token> tokens = Tokenizer.tokenize("CREATE INDEX idx_users_id ON users (id);");
        assertEquals(TokenType.CREATE, tokens.get(0).type());
        assertEquals(TokenType.INDEX, tokens.get(1).type());
        assertEquals(TokenType.IDENT, tokens.get(2).type());
        assertEquals("idx_users_id", tokens.get(2).lexeme());
        assertEquals(TokenType.ON, tokens.get(3).type());
        assertEquals(TokenType.IDENT, tokens.get(4).type());
        assertEquals("users", tokens.get(4).lexeme());
    }
}
