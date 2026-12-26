package com.minidb.sql;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Hand-written recursive-descent SQL parser producing AST {@link Statement} nodes.
 */
public final class Parser {

    private final List<Token> tokens;
    private int pos = 0;

    private Parser(List<Token> tokens) {
        this.tokens = Objects.requireNonNull(tokens, "tokens must not be null");
    }

    /**
     * Parses a single SQL statement with an optional trailing semicolon.
     */
    public static Statement parseStatement(String sql) {
        List<Token> tokens = Tokenizer.tokenize(sql);
        Parser parser = new Parser(tokens);
        if (parser.check(TokenType.EOF)) {
            Token eof = parser.peek();
            throw new SqlParseException("Empty SQL statement", eof.line(), eof.column());
        }
        Statement stmt = parser.parseSingleStatement();
        parser.match(TokenType.SEMICOLON);
        if (!parser.check(TokenType.EOF)) {
            Token extra = parser.peek();
            throw new SqlParseException("Unexpected token '" + extra.lexeme() + "'", extra.line(), extra.column());
        }
        return stmt;
    }

    /**
     * Parses a semicolon-separated SQL script of one or more statements.
     */
    public static List<Statement> parseScript(String sql) {
        List<Token> tokens = Tokenizer.tokenize(sql);
        Parser parser = new Parser(tokens);
        List<Statement> statements = new ArrayList<>();
        if (parser.check(TokenType.EOF)) {
            Token eof = parser.peek();
            throw new SqlParseException("Empty SQL script", eof.line(), eof.column());
        }
        statements.add(parser.parseSingleStatement());
        while (parser.match(TokenType.SEMICOLON)) {
            if (parser.check(TokenType.EOF)) {
                break;
            }
            statements.add(parser.parseSingleStatement());
        }
        if (!parser.check(TokenType.EOF)) {
            Token extra = parser.peek();
            throw new SqlParseException("Expected ';' before '" + extra.lexeme() + "'", extra.line(), extra.column());
        }
        return statements;
    }

    private Statement parseSingleStatement() {
        Token t = peek();
        return switch (t.type()) {
            case CREATE -> parseCreate();
            case INSERT -> parseInsert();
            case SELECT -> parseSelect();
            case UPDATE -> parseUpdate();
            case DELETE -> parseDelete();
            case BEGIN -> {
                advance();
                yield new Statement.BeginStmt();
            }
            case COMMIT -> {
                advance();
                yield new Statement.CommitStmt();
            }
            case ROLLBACK -> parseRollback();
            case SAVEPOINT -> {
                advance();
                yield new Statement.SavepointStmt(expectIdentifier("Expected savepoint name"));
            }
            case RELEASE -> {
                advance();
                expect(TokenType.SAVEPOINT, "Expected SAVEPOINT after RELEASE");
                yield new Statement.ReleaseSavepointStmt(expectIdentifier("Expected savepoint name"));
            }
            default -> throw error("Expected SQL statement", t);
        };
    }

    private Statement parseRollback() {
        expect(TokenType.ROLLBACK, "Expected ROLLBACK");
        if (match(TokenType.TO)) {
            expect(TokenType.SAVEPOINT, "Expected SAVEPOINT after ROLLBACK TO");
            return new Statement.RollbackToSavepointStmt(expectIdentifier("Expected savepoint name"));
        }
        return new Statement.RollbackStmt();
    }

    private Statement parseCreate() {
        expect(TokenType.CREATE, "Expected CREATE");
        if (match(TokenType.TABLE)) {
            return parseCreateTableBody();
        }
        if (match(TokenType.INDEX)) {
            return parseCreateIndexBody();
        }
        throw error("Expected TABLE or INDEX after CREATE", peek());
    }

    private Statement.CreateTableStmt parseCreateTableBody() {
        String tableName = expectIdentifier("Expected table name");
        expect(TokenType.LPAREN, "Expected '('");

        List<Statement.ColumnDef> cols = new ArrayList<>();
        do {
            cols.add(parseColumnDef());
        } while (match(TokenType.COMMA));

        expect(TokenType.RPAREN, "Expected ')'");
        return new Statement.CreateTableStmt(tableName, cols);
    }

    private Statement.CreateIndexStmt parseCreateIndexBody() {
        String indexName = expectIdentifier("Expected index name");
        expect(TokenType.ON, "Expected ON");
        String tableName = expectIdentifier("Expected table name");
        expect(TokenType.LPAREN, "Expected '('");
        String columnName = expectIdentifier("Expected column name");
        expect(TokenType.RPAREN, "Expected ')'");
        return new Statement.CreateIndexStmt(indexName, tableName, columnName);
    }

    private Statement.ColumnDef parseColumnDef() {
        String colName = expectIdentifier("Expected column name");
        Token typeTok = peek();
        SqlType sqlType;
        Integer varcharLen = null;

        switch (typeTok.type()) {
            case INT, INTEGER -> {
                advance();
                sqlType = SqlType.INT;
            }
            case BIGINT -> {
                advance();
                sqlType = SqlType.BIGINT;
            }
            case DOUBLE -> {
                advance();
                sqlType = SqlType.DOUBLE;
            }
            case BOOLEAN, BOOL -> {
                advance();
                sqlType = SqlType.BOOLEAN;
            }
            case VARCHAR -> {
                advance();
                sqlType = SqlType.VARCHAR;
                expect(TokenType.LPAREN, "Expected '(' after VARCHAR");
                Token lenTok = expect(TokenType.INTEGER_LITERAL, "Expected positive integer length for VARCHAR");
                try {
                    varcharLen = Integer.parseInt(lenTok.lexeme());
                } catch (NumberFormatException ex) {
                    throw error("VARCHAR length out of range: " + lenTok.lexeme(), lenTok);
                }
                if (varcharLen <= 0) {
                    throw error("VARCHAR length must be positive", lenTok);
                }
                expect(TokenType.RPAREN, "Expected ')' after VARCHAR length");
            }
            default -> throw error("Expected column data type", typeTok);
        }

        boolean nullable = true;
        if (match(TokenType.NOT)) {
            expect(TokenType.NULL, "Expected NULL after NOT");
            nullable = false;
        } else if (match(TokenType.NULL)) {
            nullable = true;
        }

        return new Statement.ColumnDef(colName, sqlType, varcharLen, nullable);
    }

    private Statement.InsertStmt parseInsert() {
        expect(TokenType.INSERT, "Expected INSERT");
        expect(TokenType.INTO, "Expected INTO");
        String tableName = expectIdentifier("Expected table name");

        List<String> columnNames = new ArrayList<>();
        if (match(TokenType.LPAREN)) {
            do {
                columnNames.add(expectIdentifier("Expected column name"));
            } while (match(TokenType.COMMA));
            expect(TokenType.RPAREN, "Expected ')'");
        }

        expect(TokenType.VALUES, "Expected VALUES");
        List<List<Expression>> rows = new ArrayList<>();
        do {
            expect(TokenType.LPAREN, "Expected '('");
            List<Expression> values = new ArrayList<>();
            do {
                values.add(parseExpression());
            } while (match(TokenType.COMMA));
            expect(TokenType.RPAREN, "Expected ')'");
            rows.add(values);
        } while (match(TokenType.COMMA));

        return new Statement.InsertStmt(tableName, columnNames, rows);
    }

    private Statement.SelectStmt parseSelect() {
        expect(TokenType.SELECT, "Expected SELECT");
        boolean selectAll = false;
        List<Expression> projections = new ArrayList<>();
        if (match(TokenType.STAR)) {
            selectAll = true;
        } else {
            do {
                projections.add(parseExpression());
            } while (match(TokenType.COMMA));
        }

        expect(TokenType.FROM, "Expected FROM");
        String tableName = expectIdentifier("Expected table name");
        Expression whereClause = match(TokenType.WHERE) ? parseExpression() : null;
        return new Statement.SelectStmt(selectAll, projections, tableName, whereClause);
    }

    private Statement.UpdateStmt parseUpdate() {
        expect(TokenType.UPDATE, "Expected UPDATE");
        String tableName = expectIdentifier("Expected table name");
        expect(TokenType.SET, "Expected SET");

        List<Statement.Assignment> assignments = new ArrayList<>();
        do {
            String colName = expectIdentifier("Expected column name");
            expect(TokenType.EQ, "Expected '='");
            Expression val = parseExpression();
            assignments.add(new Statement.Assignment(colName, val));
        } while (match(TokenType.COMMA));

        Expression whereClause = match(TokenType.WHERE) ? parseExpression() : null;
        return new Statement.UpdateStmt(tableName, assignments, whereClause);
    }

    private Statement.DeleteStmt parseDelete() {
        expect(TokenType.DELETE, "Expected DELETE");
        expect(TokenType.FROM, "Expected FROM");
        String tableName = expectIdentifier("Expected table name");
        Expression whereClause = match(TokenType.WHERE) ? parseExpression() : null;
        return new Statement.DeleteStmt(tableName, whereClause);
    }

    private Expression parseExpression() {
        return parseOr();
    }

    private Expression parseOr() {
        Expression expr = parseAnd();
        while (match(TokenType.OR)) {
            expr = new Expression.BinaryExpr(Expression.BinaryOp.OR, expr, parseAnd());
        }
        return expr;
    }

    private Expression parseAnd() {
        Expression expr = parseNot();
        while (match(TokenType.AND)) {
            expr = new Expression.BinaryExpr(Expression.BinaryOp.AND, expr, parseNot());
        }
        return expr;
    }

    private Expression parseNot() {
        if (match(TokenType.NOT)) {
            return new Expression.UnaryExpr(Expression.UnaryOp.NOT, parseNot());
        }
        return parseIsNull();
    }

    private Expression parseIsNull() {
        Expression expr = parseComparison();
        if (match(TokenType.IS)) {
            boolean negated = match(TokenType.NOT);
            expect(TokenType.NULL, "Expected NULL after IS");
            return new Expression.IsNullExpr(expr, negated);
        }
        return expr;
    }

    private Expression parseComparison() {
        Expression left = parseAdditive();
        Expression.BinaryOp op = switch (peek().type()) {
            case EQ -> Expression.BinaryOp.EQ;
            case NEQ -> Expression.BinaryOp.NEQ;
            case LT -> Expression.BinaryOp.LT;
            case LTE -> Expression.BinaryOp.LTE;
            case GT -> Expression.BinaryOp.GT;
            case GTE -> Expression.BinaryOp.GTE;
            default -> null;
        };
        if (op != null) {
            advance();
            return new Expression.BinaryExpr(op, left, parseAdditive());
        }
        return left;
    }

    private Expression parseAdditive() {
        Expression expr = parseMultiplicative();
        while (check(TokenType.PLUS) || check(TokenType.MINUS)) {
            Expression.BinaryOp op = advance().type() == TokenType.PLUS
                    ? Expression.BinaryOp.ADD
                    : Expression.BinaryOp.SUB;
            expr = new Expression.BinaryExpr(op, expr, parseMultiplicative());
        }
        return expr;
    }

    private Expression parseMultiplicative() {
        Expression expr = parseUnary();
        while (check(TokenType.STAR) || check(TokenType.SLASH)) {
            Expression.BinaryOp op = advance().type() == TokenType.STAR
                    ? Expression.BinaryOp.MUL
                    : Expression.BinaryOp.DIV;
            expr = new Expression.BinaryExpr(op, expr, parseUnary());
        }
        return expr;
    }

    private Expression parseUnary() {
        if (match(TokenType.PLUS)) {
            return new Expression.UnaryExpr(Expression.UnaryOp.POS, parseUnary());
        }
        if (match(TokenType.MINUS)) {
            return new Expression.UnaryExpr(Expression.UnaryOp.NEG, parseUnary());
        }
        return parsePrimary();
    }

    private Expression parsePrimary() {
        Token t = peek();
        return switch (t.type()) {
            case LPAREN -> {
                advance();
                Expression inner = parseExpression();
                expect(TokenType.RPAREN, "Expected ')'");
                yield inner;
            }
            case INTEGER_LITERAL -> {
                advance();
                yield new Expression.LiteralExpr(Expression.LiteralKind.INTEGER, t.lexeme());
            }
            case DOUBLE_LITERAL -> {
                advance();
                yield new Expression.LiteralExpr(Expression.LiteralKind.DOUBLE, t.lexeme());
            }
            case STRING_LITERAL -> {
                advance();
                yield new Expression.LiteralExpr(Expression.LiteralKind.STRING, t.lexeme());
            }
            case TRUE -> {
                advance();
                yield new Expression.LiteralExpr(Expression.LiteralKind.BOOLEAN, "TRUE");
            }
            case FALSE -> {
                advance();
                yield new Expression.LiteralExpr(Expression.LiteralKind.BOOLEAN, "FALSE");
            }
            case NULL -> {
                advance();
                yield new Expression.LiteralExpr(Expression.LiteralKind.NULL, "NULL");
            }
            case IDENT -> {
                advance();
                yield new Expression.ColumnRefExpr(t.lexeme());
            }
            default -> throw error("Expected expression, got '" + t.lexeme() + "'", t);
        };
    }

    private String expectIdentifier(String message) {
        Token t = expect(TokenType.IDENT, message);
        return t.lexeme();
    }

    private Token expect(TokenType type, String message) {
        Token t = peek();
        if (t.type() != type) {
            throw error(message + " (found '" + t.lexeme() + "')", t);
        }
        return advance();
    }

    private boolean match(TokenType type) {
        if (check(type)) {
            advance();
            return true;
        }
        return false;
    }

    private boolean check(TokenType type) {
        return peek().type() == type;
    }

    private Token peek() {
        return tokens.get(pos);
    }

    private Token advance() {
        Token current = tokens.get(pos);
        if (pos < tokens.size() - 1) {
            pos++;
        }
        return current;
    }

    private SqlParseException error(String message, Token token) {
        return new SqlParseException(message, token.line(), token.column());
    }
}
