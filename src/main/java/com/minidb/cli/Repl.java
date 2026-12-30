package com.minidb.cli;

import com.minidb.catalog.Column;
import com.minidb.catalog.DataType;
import com.minidb.catalog.Schema;
import com.minidb.catalog.TableInfo;
import com.minidb.catalog.Tuple;
import com.minidb.execution.Database;
import com.minidb.execution.DdlResult;
import com.minidb.execution.ExecutionException;
import com.minidb.execution.ExecutionResult;
import com.minidb.execution.QueryResult;
import com.minidb.execution.UpdateResult;
import com.minidb.index.IndexInfo;
import com.minidb.planner.PlanningException;
import com.minidb.sql.SqlParseException;
import com.minidb.storage.BufferPoolFullException;
import com.minidb.tx.DeadlockException;
import com.minidb.tx.TransactionException;
import com.minidb.tx.TransactionManager;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Interactive command-line SQL REPL supporting multi-line statements and dot-commands.
 */
public final class Repl {

    static final int MAX_HISTORY = 500;

    /** Help text per dot-command, in display order. The first line of each entry is its summary. */
    private static final Map<String, String> HELP = new LinkedHashMap<>();

    static {
        HELP.put(".tables", """
                .tables              List all tables
                Names are sorted, followed by a table count.""");
        HELP.put(".schema", """
                .schema [table]      Show columns and indexes (all tables if omitted)
                Example: .schema users""");
        HELP.put(".history", """
                .history             List statements and commands from this session
                History is kept in memory only and holds the last 500 entries.""");
        HELP.put("!n", """
                !n                   Run history entry number n again
                Example: !3""");
        HELP.put(".cancel", """
                .cancel              Discard the unfinished SQL statement
                Use it at the '...>' prompt, for example after an unclosed quote.
                A line that is exactly .cancel always cancels, even inside a string.""");
        HELP.put(".help", """
                .help [command]      Show help, or details for one command
                Example: .help schema""");
        HELP.put(".exit", """
                .exit / .quit        Exit the REPL
                An open transaction is rolled back, never committed.""");
    }

    private final Database database;
    private final BufferedReader in;
    private final PrintStream out;
    private final ArrayDeque<String> history = new ArrayDeque<>();
    private int firstHistoryNumber = 1;

    public Repl(Database database, BufferedReader in, PrintStream out) {
        this.database = Objects.requireNonNull(database, "database must not be null");
        this.in = Objects.requireNonNull(in, "in must not be null");
        this.out = Objects.requireNonNull(out, "out must not be null");
    }

    public void run() throws IOException {
        out.println("MiniDB SQL REPL. Type '.help' for commands, '.exit' to quit.");
        boolean exitRequested = false;
        try {
            exitRequested = readLoop();
        } finally {
            rollbackOpenTransaction();
        }
        if (exitRequested) {
            out.println("Bye.");
        }
    }

    /** Returns {@code true} if the user asked to exit, {@code false} at end of input. */
    private boolean readLoop() throws IOException {
        StringBuilder sqlBuffer = new StringBuilder();

        while (true) {
            out.print(sqlBuffer.isEmpty() ? "minidb> " : "   ...> ");
            out.flush();

            String line = in.readLine();
            if (line == null) {
                if (!sqlBuffer.toString().isBlank()) {
                    executeSqlInput(sqlBuffer.toString());
                }
                return false;
            }

            String trimmed = line.trim();
            if (sqlBuffer.isEmpty()) {
                if (trimmed.isEmpty()) {
                    continue;
                }
                if (trimmed.startsWith(".")) {
                    if (handleDotCommand(trimmed)) {
                        return true;
                    }
                    continue;
                }
                if (trimmed.startsWith("!")) {
                    if (recall(trimmed)) {
                        return true;
                    }
                    continue;
                }
            } else {
                String command = commandName(trimmed);
                if (stripSemicolons(trimmed).equalsIgnoreCase(".cancel")) {
                    sqlBuffer.setLength(0);
                    out.println("Statement cancelled.");
                    continue;
                }
                if (HELP.containsKey(command) || command.equals(".quit")) {
                    out.println("Note: " + command + " is read as SQL text here."
                            + " Type .cancel to discard the statement.");
                }
                sqlBuffer.append('\n');
            }
            sqlBuffer.append(line);

            if (hasTrailingUnquotedSemicolon(sqlBuffer.toString())) {
                String script = sqlBuffer.toString();
                sqlBuffer.setLength(0);
                remember(script);
                executeSqlInput(script);
            }
        }
    }

    /** First word of a line, lower-cased, without trailing semicolons. */
    private static String commandName(String line) {
        return stripSemicolons(line).split("\\s+", 2)[0].toLowerCase(Locale.ROOT);
    }

    private static String stripSemicolons(String text) {
        String result = text.strip();
        while (result.endsWith(";")) {
            result = result.substring(0, result.length() - 1).strip();
        }
        return result;
    }

    private boolean handleDotCommand(String commandLine) {
        String[] parts = stripSemicolons(commandLine).split("\\s+", 2);
        String cmd = parts[0].toLowerCase(Locale.ROOT);
        String argument = parts.length < 2 ? "" : parts[1].strip();
        if (cmd.equals(".exit") || cmd.equals(".quit")) {
            return true;
        }
        if (HELP.containsKey(cmd) && !cmd.equals(".history") && !cmd.equals(".cancel")) {
            remember(commandLine);
        }
        switch (cmd) {
            case ".help" -> printHelp(argument);
            case ".tables" -> runCatalogCommand(this::printTables);
            case ".schema" -> runCatalogCommand(() -> printSchemas(argument));
            case ".history" -> printHistory();
            case ".cancel" -> out.println("Nothing to cancel.");
            default -> out.println("Unknown command: " + TableFormatter.sanitize(cmd)
                    + " (type .help to list commands)");
        }
        return false;
    }

    private void printHelp(String topic) {
        if (!topic.isEmpty()) {
            String key = topic.toLowerCase(Locale.ROOT);
            if (key.equals("quit") || key.equals(".quit")) {
                key = ".exit";
            } else if (!key.startsWith(".") && !key.startsWith("!")) {
                key = "." + key;
            }
            String help = HELP.get(key);
            out.println(help != null ? help
                    : "No help for '" + TableFormatter.sanitize(topic) + "'. Type .help to list commands.");
            return;
        }
        out.println("Commands:");
        printHelpGroup("Database", ".tables", ".schema");
        printHelpGroup("Input and history", ".history", "!n", ".cancel");
        printHelpGroup("General", ".help", ".exit");
        out.println("SQL statements end with ';':");
        out.println("  CREATE TABLE / CREATE INDEX / INSERT / SELECT / UPDATE / DELETE");
        out.println("  BEGIN; / COMMIT; / ROLLBACK;");
        out.println("  SAVEPOINT <name>; / ROLLBACK TO SAVEPOINT <name>; / RELEASE SAVEPOINT <name>;");
    }

    private void printHelpGroup(String title, String... commands) {
        out.println(" " + title + ":");
        for (String command : commands) {
            out.println("  " + HELP.get(command).lines().findFirst().orElseThrow());
        }
    }

    private void runCatalogCommand(Runnable command) {
        try {
            command.run();
        } catch (RuntimeException ex) {
            printError(ex);
        }
    }

    private List<TableInfo> sortedTables() {
        List<TableInfo> tables = new ArrayList<>(database.listTables());
        tables.sort(Comparator.comparing(TableInfo::name, String.CASE_INSENSITIVE_ORDER));
        return tables;
    }

    private void printTables() {
        List<TableInfo> tables = sortedTables();
        if (tables.isEmpty()) {
            out.println("(no tables)");
            return;
        }
        for (TableInfo table : tables) {
            out.println(table.name());
        }
        out.println("(" + tables.size() + " table(s))");
    }

    private void printSchemas(String tableName) {
        if (tableName.isEmpty()) {
            List<TableInfo> tables = sortedTables();
            if (tables.isEmpty()) {
                out.println("(no tables)");
            }
            tables.forEach(this::printSchema);
            return;
        }
        Optional<TableInfo> info = database.getTable(tableName);
        if (info.isEmpty()) {
            out.println("Semantic Error: Unknown table: " + TableFormatter.sanitize(tableName)
                    + " (type .tables to list tables)");
        } else {
            printSchema(info.get());
        }
    }

    private void printSchema(TableInfo info) {
        out.println("Table " + info.name() + " (id=" + info.tableId() + "):");
        for (Column col : info.schema().getColumns()) {
            String typeDesc = col.type() == DataType.VARCHAR
                    ? "VARCHAR(" + col.maxLength() + ")"
                    : col.type().name();
            String nullDesc = col.nullable() ? "NULL" : "NOT NULL";
            out.println("  " + col.name() + " " + typeDesc + " " + nullDesc);
        }
        List<IndexInfo> indexes = new ArrayList<>(
                database.getIndexManager().getUsableIndexesForTable(info.tableId()));
        indexes.sort(Comparator.comparing(IndexInfo::name, String.CASE_INSENSITIVE_ORDER));
        out.println(indexes.isEmpty() ? "  Indexes: (none)" : "  Indexes:");
        for (IndexInfo index : indexes) {
            out.println("    " + TableFormatter.sanitize(index.name())
                    + " (" + info.schema().getColumn(index.columnIndex()).name() + ")");
        }
    }

    private void remember(String entry) {
        history.addLast(entry.strip());
        if (history.size() > MAX_HISTORY) {
            history.removeFirst();
            firstHistoryNumber++;
        }
    }

    private void printHistory() {
        if (history.isEmpty()) {
            out.println("(history is empty)");
            return;
        }
        int number = firstHistoryNumber;
        for (String entry : history) {
            String prefix = String.format("%4d  ", number++);
            for (String line : entry.split("\\R")) {
                out.println(prefix + TableFormatter.sanitize(line));
                prefix = "      ";
            }
        }
    }

    /** Handles {@code !n}; returns {@code true} if the recalled entry asked to exit. */
    private boolean recall(String input) {
        String digits = stripSemicolons(input).substring(1);
        int number;
        try {
            number = Integer.parseInt(digits);
        } catch (NumberFormatException ex) {
            out.println("History Error: use !n, where n is a number shown by .history");
            return false;
        }
        int index = number - firstHistoryNumber;
        if (number < firstHistoryNumber || index >= history.size()) {
            out.println("History Error: no entry " + number + " (type .history to list entries)");
            return false;
        }
        String entry = history.stream().skip(index).findFirst().orElseThrow();
        entry.lines().forEach(line -> out.println(TableFormatter.sanitize(line)));
        if (entry.startsWith(".")) {
            return handleDotCommand(entry);
        }
        remember(entry);
        executeSqlInput(entry);
        return false;
    }

    private void executeSqlInput(String sql) {
        try {
            database.executeScript(sql, this::printResult);
        } catch (SqlParseException | PlanningException | ExecutionException | TransactionException
                 | BufferPoolFullException | UncheckedIOException
                 | IllegalArgumentException | IllegalStateException | IOException ex) {
            printError(ex);
        }
    }

    private void printError(Exception ex) {
        String category = switch (ex) {
            case SqlParseException ignored -> "Syntax";
            case PlanningException ignored -> "Semantic";
            case ExecutionException ignored -> "Execution";
            case TransactionException ignored -> "Transaction";
            case BufferPoolFullException ignored -> "Resource";
            case IOException ignored -> "Storage";
            case UncheckedIOException ignored -> "Storage";
            case IllegalArgumentException ignored -> "Request";
            default -> "State";
        };
        String message = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
        out.println(category + " Error: " + TableFormatter.sanitize(message));
        if (ex instanceof DeadlockException) {
            out.println("Hint: the transaction was aborted; start again with BEGIN;");
        }
    }

    /** Rolls back a transaction left open when the session ends. Never commits. */
    private void rollbackOpenTransaction() {
        try {
            TransactionManager manager = database.getTransactionManager();
            if (manager == null || manager.currentTransaction().isEmpty()) {
                return;
            }
            out.println("Rolling back the open transaction; uncommitted changes are discarded.");
            database.execute("ROLLBACK;");
        } catch (IOException | RuntimeException ex) {
            printError(ex);
            out.println("Rollback did not complete. Recovery runs the next time the database is opened.");
        }
    }

    private void printResult(ExecutionResult result) {
        switch (result) {
            case DdlResult(String message) -> out.println(message);
            case UpdateResult(int affected) -> out.println(affected + " row(s) affected.");
            case QueryResult(Schema schema, List<Tuple> rows) ->
                    TableFormatter.format(schema, rows).forEach(out::println);
        }
    }

    /**
     * Returns {@code true} if the accumulated buffer ends (ignoring trailing whitespace and
     * single-line {@code --} comments) with an unquoted semicolon.
     */
    static boolean hasTrailingUnquotedSemicolon(String text) {
        boolean inString = false;
        boolean inComment = false;
        char lastCodeChar = '\0';

        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (inComment) {
                if (c == '\n') {
                    inComment = false;
                }
                continue;
            }
            if (inString) {
                if (c == '\'') {
                    if (i + 1 < text.length() && text.charAt(i + 1) == '\'') {
                        i++;
                    } else {
                        inString = false;
                        lastCodeChar = '\'';
                    }
                }
                continue;
            }
            if (c == '\'') {
                inString = true;
                continue;
            }
            if (c == '-' && i + 1 < text.length() && text.charAt(i + 1) == '-') {
                inComment = true;
                i++;
                continue;
            }
            if (!Character.isWhitespace(c)) {
                lastCodeChar = c;
            }
        }
        return !inString && lastCodeChar == ';';
    }
}
