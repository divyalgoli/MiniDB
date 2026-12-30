package com.minidb.cli;

import com.minidb.catalog.Column;
import com.minidb.catalog.DataType;
import com.minidb.catalog.Schema;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;
import com.minidb.execution.Database;
import com.minidb.execution.QueryResult;
import com.minidb.sql.SqlParseException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReplCliFeaturesTest {

    private static final String SETUP = "CREATE TABLE t (id INT NOT NULL, name VARCHAR(32));\n";

    @TempDir
    Path tempDir;

    private String run(String input) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (Database db = Database.open(tempDir.resolve("cli.db"));
             PrintStream out = new PrintStream(bytes, true, StandardCharsets.UTF_8)) {
            new Repl(db, new BufferedReader(new StringReader(input)), out).run();
        }
        return bytes.toString(StandardCharsets.UTF_8).replace("\r\n", "\n");
    }

    private int rowCount() throws IOException {
        try (Database db = Database.open(tempDir.resolve("cli.db"))) {
            return ((QueryResult) db.execute("SELECT * FROM t;")).rows().size();
        }
    }

    private static int count(String text, String part) {
        return text.split(java.util.regex.Pattern.quote(part), -1).length - 1;
    }

    @Test
    void rightAlignsEveryNumericTypeAndNull() {
        Schema schema = new Schema(List.of(
                new Column("i", DataType.INT, 0, true),
                new Column("bigger", DataType.BIGINT, 0, true),
                new Column("d", DataType.DOUBLE, 0, true)));
        List<String> lines = TableFormatter.format(schema, List.of(
                new Tuple(schema, List.of(Value.ofInt(-5), Value.ofBigInt(7), Value.ofDouble(1.5))),
                new Tuple(schema, List.of(Value.ofNull(DataType.INT), Value.ofNull(DataType.BIGINT),
                        Value.ofNull(DataType.DOUBLE)))));

        assertEquals("| i    | bigger | d    |", lines.get(1));
        assertEquals("|   -5 |      7 |  1.5 |", lines.get(3));
        assertEquals("| NULL |   NULL | NULL |", lines.get(4));
    }

    @Test
    void escapesControlCharactersAndMeasuresWideText() throws IOException {
        assertEquals("a\\nb\\tc\\r\\u001B[31m\\u202E\\u2028",
                TableFormatter.sanitize("a\nb\tc\r\u001b[31m\u202e\u2028"));
        assertEquals(4, TableFormatter.displayWidth("漢字"));
        assertEquals(1, TableFormatter.displayWidth("e\u0301"));

        String out = run(SETUP + "INSERT INTO t VALUES (1, 'x\ny'), (2, '漢字');\nSELECT * FROM t;\n");
        assertTrue(out.contains("|  1 | x\\ny |\n|  2 | 漢字 |\n"), out);
    }

    @Test
    void printsEmptyResultTable() throws IOException {
        String out = run(SETUP + "SELECT * FROM t;\n");
        assertTrue(out.contains("| id | name |\n+----+------+\n(0 row(s))"), out);
    }

    @Test
    void classifiesErrorsAndKeepsRunning() throws IOException {
        String out = run(SETUP
                + "SELEC;\n"
                + "SELECT * FROM missing;\n"
                + "SELECT 1 / 0 FROM t;\n"
                + "INSERT INTO t VALUES (1, 'a');\n"
                + "SELECT id / 0 FROM t;\n"
                + "COMMIT;\n"
                + ".nope\n"
                + "SELECT * FROM t;\n");
        assertTrue(out.contains("Syntax Error: "), out);
        assertTrue(out.contains("Semantic Error: Unknown table: missing"), out);
        assertTrue(out.contains("Execution Error: "), out);
        assertTrue(out.contains("Transaction Error: "), out);
        assertTrue(out.contains("Unknown command: .nope (type .help"), out);
        assertTrue(out.contains("(1 row(s))"), out);
    }

    @Test
    void keepsEarlierResultsWhenALaterStatementFails() throws IOException {
        String out = run(SETUP + "INSERT INTO t VALUES (1, 'a'); SELECT * FROM missing; "
                + "INSERT INTO t VALUES (2, 'b');\n");
        assertTrue(out.indexOf("1 row(s) affected.") >= 0, out);
        assertTrue(out.indexOf("1 row(s) affected.") < out.indexOf("Semantic Error:"), out);
        assertEquals(1, count(out, "row(s) affected."));
        assertEquals(1, rowCount());
    }

    @Test
    void parseErrorExecutesNothingAndListApiStillWorks() throws IOException {
        run(SETUP);
        try (Database db = Database.open(tempDir.resolve("cli.db"))) {
            List<Object> seen = new ArrayList<>();
            assertThrows(SqlParseException.class,
                    () -> db.executeScript("INSERT INTO t VALUES (1, 'a'); NOPE;", seen::add));
            assertTrue(seen.isEmpty());
            assertEquals(2, db.executeScript("INSERT INTO t VALUES (1, 'a'); SELECT * FROM t;").size());
        }
    }

    @Test
    void cancelDiscardsUnfinishedStatementIncludingOpenString() throws IOException {
        String out = run(SETUP
                + "INSERT INTO t VALUES (1, 'oops\n.tables\n.cancel;\n"
                + "SELECT * FROM t\n.CANCEL\n"
                + ".cancel\n.tables\n");
        assertEquals(2, count(out, "Statement cancelled."));
        assertTrue(out.contains("Note: .tables is read as SQL text here."), out);
        assertTrue(out.contains("Nothing to cancel."), out);
        assertTrue(out.contains("(1 table(s))"), out);
        assertFalse(out.contains("Error:"), out);
        assertEquals(0, rowCount());
    }

    @Test
    void cancelAcceptsAnyCaseAndTrailingSemicolons() throws IOException {
        for (String cancel : List.of(".cancel", ".CANCEL", ".Cancel;", "  .cancel ; ;  ")) {
            String out = run("SELECT *\n" + cancel + "\n.tables\n");
            assertEquals(1, count(out, "Statement cancelled."), cancel);
            assertTrue(out.contains("(no tables)"), cancel);
            assertFalse(out.contains("Error:"), cancel);
        }
    }

    @Test
    void cancelFollowedByTextStaysPartOfTheStatement() throws IOException {
        run(SETUP);
        for (String line : List.of(".cancel my order", ".CANCEL; now", ".cancelled", ".cancel -- note")) {
            String out = run("INSERT INTO t VALUES (1, 'first\n" + line + "\nlast');\nSELECT * FROM t;\n");
            assertFalse(out.contains("Statement cancelled."), line);
            assertTrue(out.contains("first\\n" + line + "\\nlast"), out);
            run("DELETE FROM t;\n");
        }
    }

    @Test
    void historyListsAndRecallsEntries() throws IOException {
        String out = run(SETUP
                + "INSERT INTO t\nVALUES (1, 'a');\n"
                + "SELECT *\n.cancel\n"
                + ".history\n"
                + "!2\n"
                + ".tables\n!4;\n");
        assertTrue(out.contains("   1  CREATE TABLE t"), out);
        assertTrue(out.contains("   2  INSERT INTO t\n      VALUES (1, 'a');"), out);
        assertFalse(out.contains("   3  "), out);
        assertEquals(2, count(out, "1 row(s) affected."));
        assertEquals(2, count(out, "(1 table(s))"));
        assertEquals(2, rowCount());
    }

    @Test
    void rejectsInvalidRecall() throws IOException {
        String out = run(".history\n!1\n!0\n!-1\n!abc\n!\n!99999999999\n");
        assertTrue(out.contains("(history is empty)"), out);
        assertEquals(6, count(out, "History Error:"));
    }

    @Test
    void historyIsBoundedAndKeepsStableNumbers() throws IOException {
        String out = run(".tables\n".repeat(Repl.MAX_HISTORY + 2) + "!2\n.history\n");
        assertTrue(out.contains("History Error: no entry 2"), out);
        assertTrue(out.contains("   3  .tables"), out);
        assertFalse(out.contains("   2  .tables"), out);
        assertTrue(out.contains(" 502  .tables"), out);
    }

    @Test
    void showsGroupedAndPerCommandHelp() throws IOException {
        String out = run(".help\n.help schema\n.help .cancel;\n.help !n\n.help quit\n.help wat\n");
        for (String part : List.of(" Database:", " Input and history:", " General:", ".exit / .quit",
                "Example: .schema users", "even inside a string", "Example: !3",
                "never committed", "No help for 'wat'")) {
            assertTrue(out.contains(part), part);
        }
    }

    @Test
    void listsSortedTablesAndSchemasWithIndexes() throws IOException {
        String out = run(".schema\n"
                + "CREATE TABLE zed (id INT NOT NULL);\n"
                + "CREATE TABLE Alpha (id INT NOT NULL, name VARCHAR(8));\n"
                + "CREATE INDEX idx_alpha ON Alpha (name);\n"
                + ".tables;\n.schema\n.schema ALPHA ;\n.schema gone;\n");
        assertTrue(out.contains("(no tables)"), out);
        assertTrue(out.contains("Alpha\nzed\n(2 table(s))"), out);
        assertEquals(2, count(out, "  Indexes:\n    idx_alpha (name)"));
        assertEquals(1, count(out, "  Indexes: (none)"));
        assertTrue(out.contains("Semantic Error: Unknown table: gone (type .tables"), out);
    }

    @Test
    void exitRollsBackOpenTransaction() throws IOException {
        run(SETUP);
        for (String exit : List.of(".exit\n", ".quit;\n", "")) {
            String out = run("BEGIN;\nINSERT INTO t VALUES (1, 'a');\nSAVEPOINT s;\n"
                    + "INSERT INTO t VALUES (2, 'b');\n" + exit);
            assertTrue(out.contains("Rolling back the open transaction"), out);
            assertFalse(out.contains("Error:"), out);
            assertEquals(!exit.isEmpty(), out.contains("Bye."));
            assertEquals(0, rowCount());
        }
    }

    @Test
    void endOfInputKeepsExplicitCommitAndRollsBackAfterBadPartialInput() throws IOException {
        run(SETUP + "BEGIN;\nINSERT INTO t VALUES (1, 'a');\nCOMMIT");
        assertEquals(1, rowCount());
        String out = run("BEGIN;\nINSERT INTO t VALUES (2, 'b');\nINSERT INTO t VALUES (3, 'c");
        assertTrue(out.contains("Syntax Error: Unterminated string literal"), out);
        assertTrue(out.contains("Rolling back"), out);
        assertEquals(1, rowCount());
    }

    @Test
    void readFailureStillRollsBack() throws IOException {
        run(SETUP);
        BufferedReader failing = new BufferedReader(new StringReader("")) {
            private int calls;

            @Override
            public String readLine() throws IOException {
                return switch (calls++) {
                    case 0 -> "BEGIN;";
                    case 1 -> "INSERT INTO t VALUES (1, 'a');";
                    default -> throw new IOException("input lost");
                };
            }
        };
        try (Database db = Database.open(tempDir.resolve("cli.db"))) {
            Repl repl = new Repl(db, failing, new PrintStream(new ByteArrayOutputStream()));
            assertThrows(IOException.class, repl::run);
        }
        assertEquals(0, rowCount());
    }
}
