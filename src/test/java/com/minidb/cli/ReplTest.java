package com.minidb.cli;

import com.minidb.execution.Database;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertTrue;

class ReplTest {

    @TempDir
    Path tempDir;

    @Test
    void executesMultiLineSqlDotCommandsAndRecoversFromErrors() throws IOException {
        Path dbFile = tempDir.resolve("repl.db");
        String input = """
                .help
                .tables
                CREATE TABLE users (
                  id INT NOT NULL,
                  name VARCHAR(32) -- comment inside multi-line DDL
                );
                .tables
                .schema users
                INSERT INTO users VALUES (1, 'a;b'), (2, NULL);
                SELECT id, name FROM users;
                SELECT * FROM nonexistent_table;
                .unknown
                .exit
                """;

        ByteArrayOutputStream outBytes = new ByteArrayOutputStream();
        try (Database db = Database.open(dbFile);
             BufferedReader reader = new BufferedReader(new StringReader(input));
             PrintStream out = new PrintStream(outBytes, true, StandardCharsets.UTF_8)) {
            new Repl(db, reader, out).run();
        }

        String output = outBytes.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("(no tables)"));
        assertTrue(output.contains("Table 'users' created."));
        assertTrue(output.contains("Table users (id=1):"));
        assertTrue(output.contains("name VARCHAR(32) NULL"));
        assertTrue(output.contains("2 row(s) affected."));
        assertTrue(output.contains("| 1  | a;b  |"));
        assertTrue(output.contains("| 2  | NULL |"));
        assertTrue(output.contains("(2 row(s))"));
        assertTrue(output.contains("Error: Unknown table: nonexistent_table"));
        assertTrue(output.contains("Unknown command: .unknown"));
        assertTrue(output.contains("Bye."));
    }
}
