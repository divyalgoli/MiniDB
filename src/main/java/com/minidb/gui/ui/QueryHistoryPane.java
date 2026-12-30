package com.minidb.gui.ui;

import com.minidb.gui.session.QueryHistoryStore;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
import javafx.geometry.Insets;
import javafx.geometry.Pos;
import javafx.scene.control.Alert;
import javafx.scene.control.Button;
import javafx.scene.control.ButtonBar;
import javafx.scene.control.ButtonType;
import javafx.scene.control.ContextMenu;
import javafx.scene.control.Label;
import javafx.scene.control.ListCell;
import javafx.scene.control.ListView;
import javafx.scene.control.MenuItem;
import javafx.scene.control.Tooltip;
import javafx.scene.input.Clipboard;
import javafx.scene.input.ClipboardContent;
import javafx.scene.input.MouseButton;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.VBox;
import javafx.stage.Window;

import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Objects;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * Bounded in-memory Query History viewer backed by {@link QueryHistoryStore}.
 * Selecting an entry loads its SQL into the Worksheet without executing it.
 */
public final class QueryHistoryPane extends BorderPane {

    private static final DateTimeFormatter TIME_FORMAT =
            DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.systemDefault());

    private final QueryHistoryStore store;
    private final ObservableList<QueryHistoryStore.HistoryEntry> items = FXCollections.observableArrayList();
    private final ListView<QueryHistoryStore.HistoryEntry> listView = new ListView<>(items);
    private final Label countLabel = new Label();
    private final Button clearButton = new Button("Clear History");

    private Consumer<QueryHistoryStore.HistoryEntry> onLoadEntry = entry -> {};
    private BooleanSupplier clearConfirmation = this::showClearConfirmationDialog;
    private Window ownerWindow;
    private boolean updatingList;

    public QueryHistoryPane(QueryHistoryStore store) {
        this.store = Objects.requireNonNull(store, "store must not be null");
        getStyleClass().add("history-pane");

        Label titleLabel = new Label("QUERY HISTORY");
        titleLabel.getStyleClass().add("section-header-title");
        countLabel.getStyleClass().add("tree-meta-text");

        clearButton.setGraphic(StudioIcons.clearIcon());
        clearButton.getStyleClass().add("toolbar-button");
        clearButton.setTooltip(new Tooltip("Clear all in-memory history entries"));
        clearButton.setOnAction(e -> requestClearHistory());

        Region spacer = new Region();
        HBox.setHgrow(spacer, Priority.ALWAYS);

        HBox header = new HBox(10, titleLabel, spacer, countLabel, clearButton);
        header.setAlignment(Pos.CENTER_LEFT);
        header.getStyleClass().add("section-header");
        setTop(header);

        listView.getStyleClass().add("history-list");
        listView.setCellFactory(lv -> createCell());
        listView.setPlaceholder(createEmptyPlaceholder());

        listView.getSelectionModel().selectedItemProperty().addListener((obs, oldItem, newItem) -> {
            if (!updatingList && newItem != null) {
                onLoadEntry.accept(newItem);
            }
        });

        MenuItem loadItem = new MenuItem("Load into SQL Worksheet");
        loadItem.setOnAction(e -> {
            QueryHistoryStore.HistoryEntry selected = listView.getSelectionModel().getSelectedItem();
            if (selected != null) {
                onLoadEntry.accept(selected);
            }
        });
        MenuItem copyItem = new MenuItem("Copy SQL");
        copyItem.setOnAction(e -> {
            QueryHistoryStore.HistoryEntry selected = listView.getSelectionModel().getSelectedItem();
            if (selected != null) {
                ClipboardContent content = new ClipboardContent();
                content.putString(selected.sql());
                Clipboard.getSystemClipboard().setContent(content);
            }
        });
        listView.setContextMenu(new ContextMenu(loadItem, copyItem));

        setCenter(listView);
        refresh();
    }

    public void setOwnerWindow(Window ownerWindow) {
        this.ownerWindow = ownerWindow;
    }

    public void setOnLoadEntry(Consumer<QueryHistoryStore.HistoryEntry> listener) {
        this.onLoadEntry = Objects.requireNonNull(listener, "listener must not be null");
    }

    void setClearConfirmation(BooleanSupplier confirmation) {
        this.clearConfirmation = Objects.requireNonNull(confirmation, "confirmation must not be null");
    }

    /**
     * Reloads entries from {@link QueryHistoryStore} in execution order and keeps the newest
     * entry visible without triggering worksheet replacement.
     */
    public void refresh() {
        List<QueryHistoryStore.HistoryEntry> snapshot = store.entries();
        updatingList = true;
        try {
            items.setAll(snapshot);
            listView.getSelectionModel().clearSelection();
            if (!snapshot.isEmpty()) {
                listView.scrollTo(snapshot.size() - 1);
            }
        } finally {
            updatingList = false;
        }
        countLabel.setText(snapshot.size() + " / " + store.maxEntries());
        clearButton.setDisable(snapshot.isEmpty());
    }

    void requestClearHistory() {
        if (store.size() == 0) {
            return;
        }
        if (clearConfirmation.getAsBoolean()) {
            store.clear();
            refresh();
        }
    }

    private boolean showClearConfirmationDialog() {
        Alert confirm = new Alert(Alert.AlertType.CONFIRMATION);
        if (ownerWindow != null) {
            confirm.initOwner(ownerWindow);
        }
        confirm.setTitle("Clear Query History");
        confirm.setHeaderText("Clear all " + store.size() + " query history entries?");
        confirm.setContentText("This removes the in-memory query history for the current Studio session.");
        ButtonType clearBtn = new ButtonType("Clear History", ButtonBar.ButtonData.OK_DONE);
        confirm.getButtonTypes().setAll(clearBtn, ButtonType.CANCEL);
        return confirm.showAndWait().orElse(ButtonType.CANCEL) == clearBtn;
    }

    private ListCell<QueryHistoryStore.HistoryEntry> createCell() {
        ListCell<QueryHistoryStore.HistoryEntry> cell = new HistoryCell();
        cell.setOnMouseClicked(event -> {
            if (event.getButton() == MouseButton.PRIMARY
                    && event.getClickCount() >= 2
                    && !cell.isEmpty()
                    && cell.getItem() != null) {
                onLoadEntry.accept(cell.getItem());
            }
        });
        return cell;
    }

    private static VBox createEmptyPlaceholder() {
        Label title = new Label("No Query History");
        title.getStyleClass().add("placeholder-title");
        Label hint = new Label(
                "Submitted SQL statements and scripts appear here. Select an entry to load it into the SQL Worksheet."
        );
        hint.getStyleClass().add("placeholder-subtitle");
        hint.setWrapText(true);
        hint.setMaxWidth(440);
        hint.setAlignment(Pos.CENTER);
        VBox box = new VBox(6, title, hint);
        box.setAlignment(Pos.CENTER);
        box.setPadding(new Insets(24));
        return box;
    }

    ListView<QueryHistoryStore.HistoryEntry> getListView() {
        return listView;
    }

    String getCountText() {
        return countLabel.getText();
    }

    boolean isClearDisabled() {
        return clearButton.isDisabled();
    }

    private static final class HistoryCell extends ListCell<QueryHistoryStore.HistoryEntry> {

        @Override
        protected void updateItem(QueryHistoryStore.HistoryEntry item, boolean empty) {
            super.updateItem(item, empty);
            if (empty || item == null) {
                setText(null);
                setGraphic(null);
                setTooltip(null);
                return;
            }
            setText(null);

            Label numLabel = new Label("#" + item.number());
            numLabel.getStyleClass().add("history-num");

            Label timeLabel = new Label(TIME_FORMAT.format(item.executedAt()));
            timeLabel.getStyleClass().add("msg-time");

            Label statusBadge = new Label(item.success() ? "OK" : "ERR");
            statusBadge.getStyleClass().addAll(
                    "msg-badge",
                    item.success() ? "msg-badge-dml" : "msg-badge-error"
            );

            Label sqlPreview = new Label(StudioFormat.formatHistoryPreview(item.sql()));
            sqlPreview.getStyleClass().add("history-sql");
            HBox.setHgrow(sqlPreview, Priority.ALWAYS);

            HBox row = new HBox(8, numLabel, timeLabel, statusBadge, sqlPreview);
            row.setAlignment(Pos.CENTER_LEFT);
            setGraphic(row);
            setTooltip(new Tooltip(item.sql()));
        }
    }
}
