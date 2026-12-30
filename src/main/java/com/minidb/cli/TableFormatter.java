package com.minidb.cli;

import com.minidb.catalog.Column;
import com.minidb.catalog.DataType;
import com.minidb.catalog.Schema;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;

import java.util.ArrayList;
import java.util.List;

/** Renders query results as aligned text tables that are safe to print on a terminal. */
final class TableFormatter {

    private TableFormatter() {
    }

    static List<String> format(Schema schema, List<Tuple> rows) {
        int columns = schema.getColumnCount();
        int[] widths = new int[columns];
        boolean[] numeric = new boolean[columns];
        String[] headers = new String[columns];
        for (int c = 0; c < columns; c++) {
            Column column = schema.getColumn(c);
            headers[c] = sanitize(column.name());
            widths[c] = displayWidth(headers[c]);
            numeric[c] = column.type() == DataType.INT
                    || column.type() == DataType.BIGINT
                    || column.type() == DataType.DOUBLE;
        }

        List<String[]> cells = new ArrayList<>(rows.size());
        for (Tuple tuple : rows) {
            String[] row = new String[columns];
            for (int c = 0; c < columns; c++) {
                Value value = tuple.getValue(c);
                row[c] = value.isNull() ? "NULL" : sanitize(value.toString());
                widths[c] = Math.max(widths[c], displayWidth(row[c]));
            }
            cells.add(row);
        }

        StringBuilder border = new StringBuilder("+");
        for (int width : widths) {
            border.append("-".repeat(width + 2)).append('+');
        }

        List<String> lines = new ArrayList<>(rows.size() + 5);
        lines.add(border.toString());
        lines.add(row(headers, widths, new boolean[columns]));
        lines.add(border.toString());
        for (String[] row : cells) {
            lines.add(row(row, widths, numeric));
        }
        if (!cells.isEmpty()) {
            lines.add(border.toString());
        }
        lines.add("(" + rows.size() + " row(s))");
        return lines;
    }

    private static String row(String[] cells, int[] widths, boolean[] alignRight) {
        StringBuilder line = new StringBuilder("|");
        for (int i = 0; i < cells.length; i++) {
            String padding = " ".repeat(widths[i] - displayWidth(cells[i]));
            line.append(' ')
                    .append(alignRight[i] ? padding + cells[i] : cells[i] + padding)
                    .append(" |");
        }
        return line.toString();
    }

    /** Escapes control, line-separator and invisible formatting characters. */
    static String sanitize(String text) {
        StringBuilder safe = new StringBuilder(text.length());
        text.codePoints().forEach(cp -> {
            switch (cp) {
                case '\n' -> safe.append("\\n");
                case '\r' -> safe.append("\\r");
                case '\t' -> safe.append("\\t");
                // Zero-width (non-)joiners are part of ordinary text in many scripts and emoji.
                case 0x200C, 0x200D -> safe.appendCodePoint(cp);
                default -> {
                    int type = Character.getType(cp);
                    if (Character.isISOControl(cp) || type == Character.FORMAT
                            || type == Character.LINE_SEPARATOR || type == Character.PARAGRAPH_SEPARATOR) {
                        for (char unit : Character.toChars(cp)) {
                            safe.append(String.format("\\u%04X", (int) unit));
                        }
                    } else {
                        safe.appendCodePoint(cp);
                    }
                }
            }
        });
        return safe.toString();
    }

    /** Approximate terminal column count: combining marks take none, East Asian and emoji take two. */
    static int displayWidth(String text) {
        return text.codePoints().map(TableFormatter::codePointWidth).sum();
    }

    private static int codePointWidth(int cp) {
        int type = Character.getType(cp);
        if (type == Character.NON_SPACING_MARK || type == Character.ENCLOSING_MARK || type == Character.FORMAT) {
            return 0;
        }
        boolean wide = (cp >= 0x1100 && cp <= 0x115F)
                || (cp >= 0x2E80 && cp <= 0xA4CF)
                || (cp >= 0xAC00 && cp <= 0xD7A3)
                || (cp >= 0xF900 && cp <= 0xFAFF)
                || (cp >= 0xFE30 && cp <= 0xFE4F)
                || (cp >= 0xFF00 && cp <= 0xFF60)
                || (cp >= 0xFFE0 && cp <= 0xFFE6)
                || (cp >= 0x1F300 && cp <= 0x1FAFF)
                || (cp >= 0x20000 && cp <= 0x3FFFD);
        return wide ? 2 : 1;
    }
}
