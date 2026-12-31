package com.minidb.gui.ui;

import com.minidb.gui.session.CatalogSnapshot;
import javafx.beans.property.ReadOnlyObjectWrapper;
import javafx.beans.property.ReadOnlyStringWrapper;
import javafx.collections.FXCollections;
import javafx.geometry.Insets;
import javafx.geometry.Orientation;
import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.control.Label;
import javafx.scene.control.SplitPane;
import javafx.scene.control.TableCell;
import javafx.scene.control.TableColumn;
import javafx.scene.control.TableView;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.VBox;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Right-hand Schema Inspector displaying the selected table's columns, data types, nullability,
 * and indexes.
 */
public final class SchemaInspectorPane extends BorderPane {

    public record ColumnRow(
            int ordinal,
            String name,
            String dataType,
            String nullability,
            String maxBytes
    ) {
    }

    public record IndexRow(
            String name,
            String columnDisplay,
            String keyType,
            String rootPage,
            String status
    ) {
    }

    private final Label tableTitleLabel = new Label("Schema Inspector");
    private final HBox pillBar = new HBox(8);
    private final BorderPane topBanner = new BorderPane();

    private final TableView<ColumnRow> columnsTable = new TableView<>();
    private final TableView<IndexRow> indexesTable = new TableView<>();
    private final Label columnsCountLabel = new Label();
    private final Label indexesCountLabel = new Label();

    private final SplitPane tablesSplit = new SplitPane();
    private final VBox emptyStateBox = new VBox(8);
    private final Label emptyTitleLabel = new Label();
    private final Label emptyDetailLabel = new Label();

    public SchemaInspectorPane() {
        getStyleClass().add("schema-inspector-pane");

        tableTitleLabel.getStyleClass().add("inspector-table-title");
        pillBar.setAlignment(Pos.CENTER_LEFT);
        HBox bannerLeft = new HBox(10, StudioIcons.tableIcon(), tableTitleLabel);
        bannerLeft.setAlignment(Pos.CENTER_LEFT);
        topBanner.setLeft(bannerLeft);
        topBanner.setRight(pillBar);
        topBanner.getStyleClass().add("inspector-banner");

        configureColumnsTable();
        configureIndexesTable();

        VBox columnsSection = buildTableSection("Columns", columnsCountLabel, columnsTable);
        VBox indexesSection = buildTableSection("Indexes", indexesCountLabel, indexesTable);

        tablesSplit.setOrientation(Orientation.VERTICAL);
        tablesSplit.getItems().addAll(columnsSection, indexesSection);
        tablesSplit.setDividerPositions(0.58);

        emptyTitleLabel.getStyleClass().add("placeholder-title");
        emptyDetailLabel.getStyleClass().add("placeholder-subtitle");
        emptyDetailLabel.setWrapText(true);
        emptyDetailLabel.setMaxWidth(460);
        emptyDetailLabel.setAlignment(Pos.CENTER);
        emptyStateBox.getChildren().addAll(emptyTitleLabel, emptyDetailLabel);
        emptyStateBox.setAlignment(Pos.CENTER);
        emptyStateBox.setPadding(new Insets(32));

        showDisconnected();
    }

    /**
     * Updates the inspector for the current catalog snapshot and optional Explorer selection.
     */
    public void inspect(CatalogSnapshot catalog, ExplorerPane.ExplorerSelection selection) {
        Objects.requireNonNull(catalog, "catalog must not be null");
        ExplorerPane.ExplorerSelection sel = selection != null ? selection : ExplorerPane.ExplorerSelection.EMPTY;

        if (!catalog.databaseOpen()) {
            showDisconnected();
            return;
        }
        if (catalog.catalogUnusable()) {
            showEmptyMessage(
                    "Catalog Unavailable",
                    "The database is currently in fail-stop / unusable state. Inspect transaction status or close and reopen the database."
            );
            return;
        }
        if (catalog.tables().isEmpty()) {
            showEmptyMessage(
                    "No Tables in " + StudioFormat.formatDatabaseName(catalog.databasePath()),
                    "This database currently contains no user tables."
            );
            return;
        }
        if (sel.table() == null) {
            showEmptyMessage(
                    "Select a Table",
                    "Choose a table, column, or index in the Database Explorer to inspect its columns, types, nullability, and indexes."
            );
            return;
        }

        CatalogSnapshot.TableSnapshot table = sel.table();
        showTableDetails(table, sel.columnName(), sel.indexName());
    }

    private void showDisconnected() {
        showEmptyMessage(
                "No Database Connected",
                "Use File -> New Database... (Ctrl+N) or Open Database... (Ctrl+O) to create or open a MiniDB .db file."
        );
    }

    private void showEmptyMessage(String title, String detail) {
        columnsTable.getItems().clear();
        indexesTable.getItems().clear();
        setTop(null);
        emptyTitleLabel.setText(title);
        emptyDetailLabel.setText(detail);
        setCenter(emptyStateBox);
    }

    private void showTableDetails(
            CatalogSnapshot.TableSnapshot table,
            String highlightedColumn,
            String highlightedIndex
    ) {
        tableTitleLabel.setText(table.name());
        pillBar.getChildren().setAll(
                pill("Table ID: " + table.tableId(), false),
                pill(table.columns().size() + (table.columns().size() == 1 ? " column" : " columns"), false),
                pill(table.indexes().size() + (table.indexes().size() == 1 ? " index" : " indexes"), false)
        );
        if (!table.indexesConsistent()) {
            pillBar.getChildren().add(pill("Indexes Inconsistent", true));
        }

        List<ColumnRow> colRows = new ArrayList<>(table.columns().size());
        for (int i = 0; i < table.columns().size(); i++) {
            CatalogSnapshot.ColumnSnapshot col = table.columns().get(i);
            colRows.add(new ColumnRow(
                    i + 1,
                    col.name(),
                    StudioFormat.formatDataType(col),
                    StudioFormat.formatNullability(col.nullable()),
                    col.maxLength() + " B"
            ));
        }
        columnsCountLabel.setText(colRows.size() + " defined");
        columnsTable.setItems(FXCollections.observableArrayList(colRows));

        List<IndexRow> idxRows = new ArrayList<>(table.indexes().size());
        if (!table.indexesConsistent()) {
            indexesCountLabel.setText("Unavailable");
            indexesTable.setPlaceholder(new Label("Index metadata for this table is marked inconsistent."));
            indexesTable.setItems(FXCollections.observableArrayList());
        } else {
            indexesTable.setPlaceholder(new Label("No indexes defined on " + table.name() + "."));
            for (CatalogSnapshot.IndexSnapshot idx : table.indexes()) {
                idxRows.add(new IndexRow(
                        idx.name(),
                        idx.columnName() + " (#" + (idx.columnIndex() + 1) + ")",
                        idx.keyType().name(),
                        "Page " + idx.rootPageId(),
                        idx.usable() ? "Usable" : "Unusable"
                ));
            }
            indexesCountLabel.setText(idxRows.size() + " defined");
            indexesTable.setItems(FXCollections.observableArrayList(idxRows));
        }

        applyRowHighlights(colRows, idxRows, highlightedColumn, highlightedIndex);

        if (getTop() != topBanner) {
            setTop(topBanner);
        }
        if (getCenter() != tablesSplit) {
            setCenter(tablesSplit);
        }
    }

    private void applyRowHighlights(
            List<ColumnRow> colRows,
            List<IndexRow> idxRows,
            String highlightedColumn,
            String highlightedIndex
    ) {
        if (highlightedColumn != null) {
            for (int i = 0; i < colRows.size(); i++) {
                if (colRows.get(i).name().equals(highlightedColumn)) {
                    columnsTable.getSelectionModel().select(i);
                    columnsTable.scrollTo(i);
                    break;
                }
            }
        } else {
            columnsTable.getSelectionModel().clearSelection();
        }

        if (highlightedIndex != null) {
            for (int i = 0; i < idxRows.size(); i++) {
                if (idxRows.get(i).name().equals(highlightedIndex)) {
                    indexesTable.getSelectionModel().select(i);
                    indexesTable.scrollTo(i);
                    break;
                }
            }
        } else {
            indexesTable.getSelectionModel().clearSelection();
        }
    }

    private void configureColumnsTable() {
        columnsTable.getStyleClass().add("studio-table");
        columnsTable.setColumnResizePolicy(TableView.CONSTRAINED_RESIZE_POLICY_FLEX_LAST_COLUMN);
        columnsTable.setPlaceholder(new Label("No columns"));

        TableColumn<ColumnRow, Number> ordCol = new TableColumn<>("#");
        ordCol.setCellValueFactory(cell -> new ReadOnlyObjectWrapper<>(cell.getValue().ordinal()));
        ordCol.setMinWidth(44);
        ordCol.setMaxWidth(52);
        ordCol.setStyle("-fx-alignment: CENTER;");

        TableColumn<ColumnRow, String> nameCol = new TableColumn<>("Column Name");
        nameCol.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().name()));
        nameCol.setMinWidth(140);

        TableColumn<ColumnRow, String> typeCol = new TableColumn<>("Data Type");
        typeCol.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().dataType()));
        typeCol.setMinWidth(120);
        typeCol.setCellFactory(col -> monoCell());

        TableColumn<ColumnRow, String> nullCol = new TableColumn<>("Nullability");
        nullCol.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().nullability()));
        nullCol.setMinWidth(100);
        nullCol.setCellFactory(col -> new TableCell<>() {
            @Override
            protected void updateItem(String item, boolean empty) {
                super.updateItem(item, empty);
                if (empty || item == null) {
                    setText(null);
                    setStyle("");
                } else {
                    setText(item);
                    setStyle("NOT NULL".equals(item)
                            ? "-fx-font-weight: bold; -fx-text-fill: #0f766e;"
                            : "-fx-text-fill: #64748b;");
                }
            }
        });

        TableColumn<ColumnRow, String> sizeCol = new TableColumn<>("Max Bytes");
        sizeCol.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().maxBytes()));
        sizeCol.setMinWidth(90);
        sizeCol.setCellFactory(col -> monoCell());

        columnsTable.getColumns().setAll(List.of(ordCol, nameCol, typeCol, nullCol, sizeCol));
    }

    private void configureIndexesTable() {
        indexesTable.getStyleClass().add("studio-table");
        indexesTable.setColumnResizePolicy(TableView.CONSTRAINED_RESIZE_POLICY_FLEX_LAST_COLUMN);
        indexesTable.setPlaceholder(new Label("No indexes defined"));

        TableColumn<IndexRow, String> nameCol = new TableColumn<>("Index Name");
        nameCol.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().name()));
        nameCol.setMinWidth(150);

        TableColumn<IndexRow, String> columnCol = new TableColumn<>("Indexed Column");
        columnCol.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().columnDisplay()));
        columnCol.setMinWidth(130);

        TableColumn<IndexRow, String> keyTypeCol = new TableColumn<>("Key Type");
        keyTypeCol.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().keyType()));
        keyTypeCol.setMinWidth(95);
        keyTypeCol.setCellFactory(col -> monoCell());

        TableColumn<IndexRow, String> rootPageCol = new TableColumn<>("Root Page");
        rootPageCol.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().rootPage()));
        rootPageCol.setMinWidth(90);
        rootPageCol.setCellFactory(col -> monoCell());

        TableColumn<IndexRow, String> statusCol = new TableColumn<>("Status");
        statusCol.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().status()));
        statusCol.setMinWidth(90);
        statusCol.setCellFactory(col -> new TableCell<>() {
            @Override
            protected void updateItem(String item, boolean empty) {
                super.updateItem(item, empty);
                if (empty || item == null) {
                    setText(null);
                    setStyle("");
                } else {
                    setText(item);
                    setStyle("Usable".equals(item)
                            ? "-fx-font-weight: bold; -fx-text-fill: #166534;"
                            : "-fx-font-weight: bold; -fx-text-fill: #b91c1c;");
                }
            }
        });

        indexesTable.getColumns().setAll(List.of(nameCol, columnCol, keyTypeCol, rootPageCol, statusCol));
    }

    private static <T> TableCell<T, String> monoCell() {
        return new TableCell<>() {
            @Override
            protected void updateItem(String item, boolean empty) {
                super.updateItem(item, empty);
                setText(empty ? null : item);
                if (!getStyleClass().contains("mono-cell")) {
                    getStyleClass().add("mono-cell");
                }
            }
        };
    }

    private static VBox buildTableSection(String title, Label countLabel, Node content) {
        Label titleLabel = new Label(title);
        titleLabel.getStyleClass().add("section-header-title");
        countLabel.getStyleClass().add("tree-meta-text");
        Region spacer = new Region();
        HBox.setHgrow(spacer, Priority.ALWAYS);

        HBox header = new HBox(8, titleLabel, spacer, countLabel);
        header.setAlignment(Pos.CENTER_LEFT);
        header.getStyleClass().add("section-header");

        VBox box = new VBox(header, content);
        VBox.setVgrow(content, Priority.ALWAYS);
        return box;
    }

    private static Label pill(String text, boolean warning) {
        Label label = new Label(text);
        label.getStyleClass().add(warning ? "meta-pill-warn" : "meta-pill");
        return label;
    }

    TableView<ColumnRow> getColumnsTable() {
        return columnsTable;
    }

    TableView<IndexRow> getIndexesTable() {
        return indexesTable;
    }

    String getInspectedTableTitle() {
        return tableTitleLabel.getText();
    }
}
