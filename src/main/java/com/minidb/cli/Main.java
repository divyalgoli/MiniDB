package com.minidb.cli;

import com.minidb.execution.Database;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

/**
 * CLI entry point launching the MiniDB interactive SQL REPL.
 */
public final class Main {

    private Main() {
    }

    public static void main(String[] args) {
        Path dbPath = Path.of(args.length > 0 ? args[0] : "minidb.db");
        try (Database db = Database.open(dbPath)) {
            BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            new Repl(db, reader, System.out).run();
        } catch (IOException | RuntimeException ex) {
            System.err.println("MiniDB fatal error: " + ex.getMessage());
            System.exit(1);
        }
    }
}
