package com.minidb.cli;

import com.minidb.catalog.Column;
import com.minidb.catalog.DataType;
import com.minidb.catalog.Schema;
import com.minidb.catalog.TableInfo;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;
import com.minidb.execution.Database;
import com.minidb.execution.DdlResult;
import com.minidb.execution.ExecutionException;
import com.minidb.execution.ExecutionResult;
import com.minidb.execution.QueryResult;
import com.minidb.execution.UpdateResult;
import com.minidb.planner.PlanningException;
import com.minidb.sql.SqlParseException;
import com.minidb.tx.TransactionException;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

/**
 * Interactive command-line SQL REPL supporting multi-line statements and dot-commands.
 */
public final class Repl {

    private final Database database;
    private final BufferedReader in;
    private final PrintStream out;

    public Repl(Database database, BufferedReader in, PrintStream out) {
        this.database = Objects.requireNonNull(database, "database must not be null");
        this.in = Objects.requireNonNull(in, "in must not be null");
        this.out = Objects.requireNonNull(out, "out must not be null");
    }

    public void run() throws IOException {
        out.println("MiniDB SQL REPL. Type '.help' for commands, '.exit' to quit.");
        StringBuilder sqlBuffer = new StringBuilder();

        while (true) {
            out.print(sqlBuffer.isEmpty() ? "minidb> " : "   ...> ");
            out.flush();

            String line = in.readLine();
            if (line == null) {
                if (!sqlBuffer.toString().isBlank()) {
                    executeSqlInput(sqlBuffer.toString());
                }
                break;
            }

            String trimmed = line.trim();
            if (sqlBuffer.isEmpty() && trimmed.isEmpty()) {
                continue;
            }

            if (sqlBuffer.isEmpty() && trimmed.startsWith(".")) {
                if (handleDotCommand(trimmed)) {
                    break;
                }
                continue;
            }

            if (!sqlBuffer.isEmpty()) {
                sqlBuffer.append('\n');
            }
            sqlBuffer.append(line);

            if (hasTrailingUnquotedSemicolon(sqlBuffer.toString())) {
                String script = sqlBuffer.toString();
                sqlBuffer.setLength(0);
                executeSqlInput(script);
            }
        }
    }

    private boolean handleDotCommand(String commandLine) {
        String[] parts = commandLine.split("\\s+", 2);
        String cmd = parts[0].toLowerCase(Locale.ROOT);
        switch (cmd) {
            case ".exit", ".quit" -> {
                out.println("Bye.");
                return true;
            }
            case ".help" -> {
                out.println("Commands:");
                out.println("  .help             Show this help message");
                out.println("  .tables           List all tables");
                out.println("  .schema <table>   Show schema for a table");
                out.println("  .exit / .quit     Exit the REPL");
                out.println("SQL statements end with ';':");
                out.println("  CREATE TABLE / CREATE INDEX / INSERT / SELECT / UPDATE / DELETE");
                out.println("  BEGIN; / COMMIT; / ROLLBACK;");
                out.println("  SAVEPOINT <name>; / ROLLBACK TO SAVEPOINT <name>; / RELEASE SAVEPOINT <name>;");
            }
            case ".tables" -> {
                try {
                    List<TableInfo> tables = database.listTables();
                    if (tables.isEmpty()) {
                        out.println("(no tables)");
                    } else {
                        for (TableInfo table : tables) {
                            out.println(table.name());
                        }
                    }
                } catch (RuntimeException ex) {
                    out.println("Error: " + ex.getMessage());
                }
            }
            case ".schema" -> {
                if (parts.length < 2 || parts[1].isBlank()) {
                    out.println("Usage: .schema <table_name>");
                } else {
                    String tableName = parts[1].trim();
                    try {
                        Optional<TableInfo> info = database.getTable(tableName);
                        if (info.isEmpty()) {
                            out.println("Error: Unknown table: " + tableName);
                        } else {
                            printSchema(info.get());
                        }
                    } catch (RuntimeException ex) {
                        out.println("Error: " + ex.getMessage());
                    }
                }
            }
            default -> out.println("Unknown command: " + cmd);
        }
        return false;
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
    }

    private void executeSqlInput(String sql) {
        try {
            List<ExecutionResult> results = database.executeScript(sql);
            for (ExecutionResult result : results) {
                printResult(result);
            }
        } catch (SqlParseException | PlanningException | ExecutionException | TransactionException
                 | IllegalArgumentException | IllegalStateException | IOException ex) {
            out.println("Error: " + ex.getMessage());
        }
    }

    private void printResult(ExecutionResult result) {
        switch (result) {
            case DdlResult(String message) -> out.println(message);
            case UpdateResult(int affected) -> out.println(affected + " row(s) affected.");
            case QueryResult(Schema schema, List<Tuple> rows) -> printQueryResult(schema, rows);
        }
    }

    private void printQueryResult(Schema schema, List<Tuple> rows) {
        int colCount = schema.getColumnCount();
        int[] widths = new int[colCount];
        String[] headers = new String[colCount];
        for (int c = 0; c < colCount; c++) {
            headers[c] = schema.getColumn(c).name();
            widths[c] = headers[c].length();
        }

        List<String[]> formattedRows = new ArrayList<>(rows.size());
        for (Tuple tuple : rows) {
            String[] cells = new String[colCount];
            for (int c = 0; c < colCount; c++) {
                cells[c] = formatValue(tuple.getValue(c));
                widths[c] = Math.max(widths[c], cells[c].length());
            }
            formattedRows.add(cells);
        }

        String border = buildBorder(widths);
        out.println(border);
        out.println(buildRow(headers, widths));
        out.println(border);
        for (String[] cells : formattedRows) {
            out.println(buildRow(cells, widths));
        }
        if (!formattedRows.isEmpty()) {
            out.println(border);
        }
        out.println("(" + rows.size() + " row(s))");
    }

    private static String formatValue(Value value) {
        return value.isNull() ? "NULL" : value.toString();
    }

    private static String buildBorder(int[] widths) {
        StringBuilder sb = new StringBuilder("+");
        for (int w : widths) {
            sb.append("-".repeat(w + 2)).append('+');
        }
        return sb.toString();
    }

    private static String buildRow(String[] cells, int[] widths) {
        StringBuilder sb = new StringBuilder("|");
        for (int i = 0; i < cells.length; i++) {
            sb.append(' ').append(cells[i]).append(" ".repeat(widths[i] - cells[i].length())).append(" |");
        }
        return sb.toString();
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
