package com.minidb.gui.ui;

import com.minidb.gui.session.CatalogSnapshot;
import com.minidb.gui.session.ScriptExecutionReport;
import com.minidb.gui.session.StatementOutcome;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
import javafx.geometry.Pos;
import javafx.scene.control.Button;
import javafx.scene.control.ContextMenu;
import javafx.scene.control.Label;
import javafx.scene.control.ListCell;
import javafx.scene.control.ListView;
import javafx.scene.control.MenuItem;
import javafx.scene.input.Clipboard;
import javafx.scene.input.ClipboardContent;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Objects;

/**
 * Execution Messages log showing DDL/DML/query outcomes, CLI-consistent categorized errors,
 * durations, and transaction status updates.
 */
public final class ExecutionMessagesPane extends BorderPane {

    private static final DateTimeFormatter TIME_FORMAT = DateTimeFormatter.ofPattern("HH:mm:ss");
    private static final int MAX_ENTRIES = 500;

    public enum Level {
        QUERY,
        DML,
        DDL,
        ERROR,
        TX,
        INFO
    }

    public record MessageEntry(
            String time,
            Level level,
            String message,
            String detail,
            String duration
    ) {
        public MessageEntry {
            Objects.requireNonNull(time, "time must not be null");
            Objects.requireNonNull(level, "level must not be null");
            Objects.requireNonNull(message, "message must not be null");
        }

        String formattedForClipboard() {
            StringBuilder sb = new StringBuilder("[").append(time).append("] [").append(level).append("] ").append(message);
            if (duration != null && !duration.isBlank()) {
                sb.append(" (").append(duration).append(")");
            }
            if (detail != null && !detail.isBlank()) {
                sb.append(" — ").append(detail);
            }
            return sb.toString();
        }
    }

    private final ObservableList<MessageEntry> entries = FXCollections.observableArrayList();
    private final ListView<MessageEntry> messageList = new ListView<>(entries);
    private final Label countLabel = new Label("0 entries");
    private final Button clearButton = new Button("Clear");

    public ExecutionMessagesPane() {
        getStyleClass().add("messages-pane");

        Label titleLabel = new Label("EXECUTION MESSAGES");
        titleLabel.getStyleClass().add("section-header-title");
        countLabel.getStyleClass().add("tree-meta-text");
        clearButton.getStyleClass().add("toolbar-button");
        clearButton.setOnAction(e -> clearMessages());

        Region spacer = new Region();
        HBox.setHgrow(spacer, Priority.ALWAYS);

        HBox header = new HBox(10, titleLabel, spacer, countLabel, clearButton);
        header.setAlignment(Pos.CENTER_LEFT);
        header.getStyleClass().add("section-header");
        setTop(header);

        messageList.getStyleClass().add("messages-list");
        messageList.setPlaceholder(new Label("No execution messages yet."));
        messageList.setCellFactory(lv -> new MessageCell());

        MenuItem copyItem = new MenuItem("Copy Message");
        copyItem.setOnAction(e -> {
            MessageEntry selected = messageList.getSelectionModel().getSelectedItem();
            if (selected != null) {
                ClipboardContent content = new ClipboardContent();
                content.putString(selected.formattedForClipboard());
                Clipboard.getSystemClipboard().setContent(content);
            }
        });
        MenuItem clearItem = new MenuItem("Clear Messages");
        clearItem.setOnAction(e -> clearMessages());
        messageList.setContextMenu(new ContextMenu(copyItem, clearItem));

        setCenter(messageList);
    }

    public void appendInfo(String message) {
        append(Level.INFO, message, null, null);
    }

    public void appendError(Throwable error, String contextDetail) {
        StudioFormat.CategorizedError categorized = StudioFormat.categorizeError(error);
        String detail = mergeDetail(contextDetail, categorized.hint());
        append(Level.ERROR, categorized.formattedLine(), detail, null);
    }

    /**
     * Appends structured entries for every completed outcome in {@code report}, any failure
     * (preserving prior statement outcomes), and transaction state transitions.
     */
    public void recordExecutionReport(
            ScriptExecutionReport report,
            boolean scriptMode,
            CatalogSnapshot.TransactionStatusSnapshot previousTx
    ) {
        Objects.requireNonNull(report, "report must not be null");
        List<StatementOutcome> outcomes = report.outcomes();
        boolean multi = scriptMode && (outcomes.size() > 1 || report.failure() != null);

        for (int i = 0; i < outcomes.size(); i++) {
            StatementOutcome outcome = outcomes.get(i);
            String prefix = multi ? "#" + (i + 1) + ": " : "";
            String dur = StudioFormat.formatDuration(outcome.elapsedNanos());
            switch (outcome) {
                case StatementOutcome.QueryOutcome q -> append(
                        Level.QUERY,
                        prefix + "Query returned " + q.grid().rowCount()
                                + (q.grid().rowCount() == 1 ? " row" : " rows")
                                + " (" + q.grid().columnCount()
                                + (q.grid().columnCount() == 1 ? " column)" : " columns)"),
                        null,
                        dur
                );
                case StatementOutcome.UpdateOutcome u -> append(
                        Level.DML,
                        prefix + u.affectedRows() + " row(s) affected.",
                        null,
                        dur
                );
                case StatementOutcome.DdlOutcome d -> append(
                        Level.DDL,
                        prefix + d.message(),
                        null,
                        dur
                );
            }
        }

        if (report.failure() != null) {
            StudioFormat.CategorizedError err = StudioFormat.categorizeError(report.failure());
            String prefix = multi ? "#" + (outcomes.size() + 1) + ": " : "";
            String preservationNote = outcomes.isEmpty()
                    ? null
                    : "Preserved " + outcomes.size() + " earlier completed statement outcome(s) before failure.";
            String detail = mergeDetail(preservationNote, err.hint());
            append(
                    Level.ERROR,
                    prefix + err.formattedLine(),
                    detail,
                    StudioFormat.formatDuration(report.totalElapsedNanos())
            );
        } else if (multi) {
            append(
                    Level.INFO,
                    "Script completed (" + outcomes.size() + " statements).",
                    null,
                    StudioFormat.formatDuration(report.totalElapsedNanos())
            );
        }

        recordTransactionChangeIfNeeded(previousTx, report.catalog().transaction());
    }

    public void recordTransactionChangeIfNeeded(
            CatalogSnapshot.TransactionStatusSnapshot previousTx,
            CatalogSnapshot.TransactionStatusSnapshot currentTx
    ) {
        if (currentTx == null || Objects.equals(previousTx, currentTx)) {
            return;
        }
        if (currentTx.failStop()) {
            append(Level.ERROR, "Transaction state: " + StudioFormat.formatTransactionBadge(currentTx),
                    "Database operations are fail-stopped until the database is closed and reopened.", null);
        } else if (currentTx.active()) {
            append(Level.TX, "Transaction active: " + StudioFormat.formatTransactionBadge(currentTx), null, null);
        } else if (previousTx != null && previousTx.active()) {
            append(Level.TX, "Transaction ended (TX: None).", null, null);
        }
    }

    public void clearMessages() {
        entries.clear();
        countLabel.setText("0 entries");
    }

    private void append(Level level, String message, String detail, String duration) {
        MessageEntry entry = new MessageEntry(LocalTime.now().format(TIME_FORMAT), level, message, detail, duration);
        entries.add(entry);
        while (entries.size() > MAX_ENTRIES) {
            entries.removeFirst();
        }
        countLabel.setText(entries.size() + (entries.size() == 1 ? " entry" : " entries"));
        messageList.scrollTo(entries.size() - 1);
    }

    private static String mergeDetail(String first, String second) {
        if (first == null || first.isBlank()) {
            return second;
        }
        if (second == null || second.isBlank()) {
            return first;
        }
        return first + " " + second;
    }

    ObservableList<MessageEntry> getEntries() {
        return entries;
    }

    private static final class MessageCell extends ListCell<MessageEntry> {

        @Override
        protected void updateItem(MessageEntry item, boolean empty) {
            super.updateItem(item, empty);
            if (empty || item == null) {
                setText(null);
                setGraphic(null);
                return;
            }
            setText(null);

            Label timeLabel = new Label(item.time());
            timeLabel.getStyleClass().add("msg-time");

            Label levelBadge = new Label(item.level().name());
            levelBadge.getStyleClass().addAll("msg-badge", "msg-badge-" + item.level().name().toLowerCase());

            Label primary = new Label(item.message());
            primary.setWrapText(true);
            primary.getStyleClass().add(item.level() == Level.ERROR ? "msg-text-error" : "msg-text");
            HBox.setHgrow(primary, Priority.ALWAYS);

            HBox row = new HBox(8, timeLabel, levelBadge, primary);
            row.setAlignment(Pos.CENTER_LEFT);

            if (item.duration() != null && !item.duration().isBlank()) {
                Label dur = new Label(item.duration());
                dur.getStyleClass().add("msg-duration");
                row.getChildren().add(dur);
            }

            if (item.detail() == null || item.detail().isBlank()) {
                setGraphic(row);
            } else {
                Label detail = new Label(item.detail());
                detail.setWrapText(true);
                detail.getStyleClass().add("msg-detail");
                javafx.scene.layout.VBox box = new javafx.scene.layout.VBox(3, row, detail);
                setGraphic(box);
            }
        }
    }
}
