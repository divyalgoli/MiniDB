package com.minidb.gui.ui;

import com.minidb.gui.session.CatalogSnapshot;
import javafx.geometry.Insets;
import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.control.Label;
import javafx.scene.control.TreeCell;
import javafx.scene.control.TreeItem;
import javafx.scene.control.TreeView;
import javafx.scene.control.Tooltip;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.VBox;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Left-hand Database Explorer tree showing the open database, tables, columns, and indexes.
 */
public final class ExplorerPane extends BorderPane {

    public record ExplorerSelection(
            CatalogSnapshot.TableSnapshot table,
            String columnName,
            String indexName
    ) {
        public static final ExplorerSelection EMPTY = new ExplorerSelection(null, null, null);
    }

    enum GroupKind {
        COLUMNS,
        INDEXES
    }

    sealed interface ExplorerNode permits DatabaseNode, TableNode, GroupNode, ColumnNode, IndexNode, NoticeNode {
    }

    record DatabaseNode(Path path, int tableCount) implements ExplorerNode {
    }

    record TableNode(CatalogSnapshot.TableSnapshot table) implements ExplorerNode {
    }

    record GroupNode(String tableName, GroupKind kind, String title) implements ExplorerNode {
    }

    record ColumnNode(String tableName, CatalogSnapshot.ColumnSnapshot column) implements ExplorerNode {
    }

    record IndexNode(String tableName, CatalogSnapshot.IndexSnapshot index) implements ExplorerNode {
    }

    record NoticeNode(String text, boolean warning) implements ExplorerNode {
    }

    private final TreeView<ExplorerNode> treeView = new TreeView<>();
    private final Node emptyPlaceholder = createEmptyPlaceholder();
    private final Label countLabel = new Label();
    private Consumer<ExplorerSelection> selectionListener = sel -> {};

    private CatalogSnapshot currentCatalog = CatalogSnapshot.closed();
    private Path lastDatabasePath;
    private boolean updatingTree;

    public ExplorerPane() {
        getStyleClass().add("explorer-pane");
        setMinWidth(220);
        setPrefWidth(270);

        Label headerTitle = new Label("DATABASE EXPLORER");
        headerTitle.getStyleClass().add("pane-header-title");
        countLabel.getStyleClass().add("tree-meta-text");
        Region spacer = new Region();
        HBox.setHgrow(spacer, Priority.ALWAYS);
        HBox header = new HBox(8, headerTitle, spacer, countLabel);
        header.setAlignment(Pos.CENTER_LEFT);
        header.getStyleClass().add("pane-header");
        setTop(header);

        treeView.getStyleClass().add("explorer-tree");
        treeView.setShowRoot(true);
        treeView.setCellFactory(tv -> new ExplorerTreeCell());

        treeView.getSelectionModel().selectedItemProperty().addListener((obs, oldItem, newItem) -> {
            if (!updatingTree) {
                selectionListener.accept(resolveSelection(newItem));
            }
        });

        setCenter(emptyPlaceholder);
    }

    public void setOnSelectionChanged(Consumer<ExplorerSelection> listener) {
        this.selectionListener = Objects.requireNonNull(listener, "listener must not be null");
    }

    /**
     * Rebuilds the Explorer tree from an immutable {@link CatalogSnapshot} while preserving expansion
     * and selection state whenever the same database remains open.
     */
    public void updateCatalog(CatalogSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot must not be null");
        CatalogSnapshot previousCatalog = this.currentCatalog;
        this.currentCatalog = snapshot;

        if (!snapshot.databaseOpen()) {
            this.lastDatabasePath = null;
            this.countLabel.setText("");
            updatingTree = true;
            try {
                treeView.setRoot(null);
            } finally {
                updatingTree = false;
            }
            if (getCenter() != emptyPlaceholder) {
                setCenter(emptyPlaceholder);
            }
            selectionListener.accept(ExplorerSelection.EMPTY);
            return;
        }

        boolean sameDatabase = previousCatalog.databaseOpen()
                && Objects.equals(lastDatabasePath, snapshot.databasePath());
        Set<String> expandedTables = new HashSet<>();
        Set<String> expandedGroups = new HashSet<>();
        SelectionKey previousKey = null;

        if (sameDatabase && treeView.getRoot() != null) {
            captureExpansion(treeView.getRoot(), expandedTables, expandedGroups);
            previousKey = captureSelection(treeView.getSelectionModel().getSelectedItem());
        }
        this.lastDatabasePath = snapshot.databasePath();
        this.countLabel.setText(snapshot.tables().size() + (snapshot.tables().size() == 1 ? " table" : " tables"));

        TreeItem<ExplorerNode> rootItem = new TreeItem<>(
                new DatabaseNode(snapshot.databasePath(), snapshot.tables().size())
        );
        rootItem.setExpanded(true);

        Map<String, TreeItem<ExplorerNode>> tableItemsByName = new HashMap<>();
        Map<String, TreeItem<ExplorerNode>> columnItemsByKey = new HashMap<>();
        Map<String, TreeItem<ExplorerNode>> indexItemsByKey = new HashMap<>();

        if (snapshot.catalogUnusable()) {
            TreeItem<ExplorerNode> warnItem = new TreeItem<>(
                    new NoticeNode("Catalog unusable (recovery or transaction fail-stop)", true)
            );
            rootItem.getChildren().add(warnItem);
        } else if (snapshot.tables().isEmpty()) {
            rootItem.getChildren().add(new TreeItem<>(new NoticeNode("(No tables)", false)));
        } else {
            boolean defaultExpandTables = !sameDatabase && snapshot.tables().size() <= 10;
            for (CatalogSnapshot.TableSnapshot table : snapshot.tables()) {
                TreeItem<ExplorerNode> tableItem = new TreeItem<>(new TableNode(table));
                tableItem.setExpanded(sameDatabase ? expandedTables.contains(table.name()) : defaultExpandTables);
                tableItemsByName.put(table.name(), tableItem);

                TreeItem<ExplorerNode> colsGroup = new TreeItem<>(new GroupNode(
                        table.name(), GroupKind.COLUMNS, "Columns (" + table.columns().size() + ")"
                ));
                String colsGroupKey = groupKey(table.name(), GroupKind.COLUMNS);
                colsGroup.setExpanded(sameDatabase ? expandedGroups.contains(colsGroupKey) : true);
                for (CatalogSnapshot.ColumnSnapshot col : table.columns()) {
                    TreeItem<ExplorerNode> colItem = new TreeItem<>(new ColumnNode(table.name(), col));
                    colsGroup.getChildren().add(colItem);
                    columnItemsByKey.put(memberKey(table.name(), col.name()), colItem);
                }

                TreeItem<ExplorerNode> idxGroup = new TreeItem<>(new GroupNode(
                        table.name(), GroupKind.INDEXES, "Indexes (" + table.indexes().size() + ")"
                ));
                String idxGroupKey = groupKey(table.name(), GroupKind.INDEXES);
                idxGroup.setExpanded(sameDatabase
                        ? expandedGroups.contains(idxGroupKey)
                        : (!table.indexes().isEmpty() || !table.indexesConsistent()));
                if (!table.indexesConsistent()) {
                    idxGroup.getChildren().add(new TreeItem<>(
                            new NoticeNode("Index metadata inconsistent (unavailable)", true)
                    ));
                } else {
                    for (CatalogSnapshot.IndexSnapshot idx : table.indexes()) {
                        TreeItem<ExplorerNode> idxItem = new TreeItem<>(new IndexNode(table.name(), idx));
                        idxGroup.getChildren().add(idxItem);
                        indexItemsByKey.put(memberKey(table.name(), idx.name()), idxItem);
                    }
                }

                tableItem.getChildren().add(colsGroup);
                tableItem.getChildren().add(idxGroup);
                rootItem.getChildren().add(tableItem);
            }
        }

        TreeItem<ExplorerNode> targetSelection = restoreSelection(
                previousKey, sameDatabase, snapshot, tableItemsByName, columnItemsByKey, indexItemsByKey
        );

        updatingTree = true;
        try {
            treeView.setRoot(rootItem);
            if (targetSelection != null) {
                treeView.getSelectionModel().select(targetSelection);
            } else {
                treeView.getSelectionModel().clearSelection();
            }
        } finally {
            updatingTree = false;
        }
        if (getCenter() != treeView) {
            setCenter(treeView);
        }

        selectionListener.accept(resolveSelection(treeView.getSelectionModel().getSelectedItem()));
    }

    private TreeItem<ExplorerNode> restoreSelection(
            SelectionKey previousKey,
            boolean sameDatabase,
            CatalogSnapshot snapshot,
            Map<String, TreeItem<ExplorerNode>> tableItems,
            Map<String, TreeItem<ExplorerNode>> columnItems,
            Map<String, TreeItem<ExplorerNode>> indexItems
    ) {
        if (sameDatabase && previousKey != null) {
            if (previousKey.columnName != null) {
                TreeItem<ExplorerNode> match = columnItems.get(memberKey(previousKey.tableName, previousKey.columnName));
                if (match != null) {
                    return match;
                }
            }
            if (previousKey.indexName != null) {
                TreeItem<ExplorerNode> match = indexItems.get(memberKey(previousKey.tableName, previousKey.indexName));
                if (match != null) {
                    return match;
                }
            }
            if (previousKey.tableName != null) {
                TreeItem<ExplorerNode> match = tableItems.get(previousKey.tableName);
                if (match != null) {
                    return match;
                }
            }
        }
        if (!snapshot.tables().isEmpty()) {
            return tableItems.get(snapshot.tables().getFirst().name());
        }
        return null;
    }

    private ExplorerSelection resolveSelection(TreeItem<ExplorerNode> item) {
        if (item == null || item.getValue() == null || !currentCatalog.databaseOpen()) {
            return ExplorerSelection.EMPTY;
        }
        return switch (item.getValue()) {
            case TableNode(CatalogSnapshot.TableSnapshot table) -> new ExplorerSelection(table, null, null);
            case GroupNode(String tableName, GroupKind ignored, String ignoredTitle) ->
                    new ExplorerSelection(findTable(tableName), null, null);
            case ColumnNode(String tableName, CatalogSnapshot.ColumnSnapshot col) ->
                    new ExplorerSelection(findTable(tableName), col.name(), null);
            case IndexNode(String tableName, CatalogSnapshot.IndexSnapshot idx) ->
                    new ExplorerSelection(findTable(tableName), null, idx.name());
            case DatabaseNode ignored -> ExplorerSelection.EMPTY;
            case NoticeNode ignored -> {
                TreeItem<ExplorerNode> parent = item.getParent();
                yield parent != null ? resolveSelection(parent) : ExplorerSelection.EMPTY;
            }
        };
    }

    private CatalogSnapshot.TableSnapshot findTable(String tableName) {
        for (CatalogSnapshot.TableSnapshot t : currentCatalog.tables()) {
            if (t.name().equals(tableName)) {
                return t;
            }
        }
        return null;
    }

    private static void captureExpansion(
            TreeItem<ExplorerNode> node,
            Set<String> expandedTables,
            Set<String> expandedGroups
    ) {
        if (node == null || node.getValue() == null) {
            return;
        }
        if (node.isExpanded()) {
            switch (node.getValue()) {
                case TableNode(CatalogSnapshot.TableSnapshot table) -> expandedTables.add(table.name());
                case GroupNode(String tableName, GroupKind kind, String ignored) ->
                        expandedGroups.add(groupKey(tableName, kind));
                default -> {
                }
            }
        }
        for (TreeItem<ExplorerNode> child : node.getChildren()) {
            captureExpansion(child, expandedTables, expandedGroups);
        }
    }

    private static SelectionKey captureSelection(TreeItem<ExplorerNode> item) {
        if (item == null || item.getValue() == null) {
            return null;
        }
        return switch (item.getValue()) {
            case TableNode(CatalogSnapshot.TableSnapshot table) -> new SelectionKey(table.name(), null, null);
            case GroupNode(String tableName, GroupKind ignored, String ignoredTitle) ->
                    new SelectionKey(tableName, null, null);
            case ColumnNode(String tableName, CatalogSnapshot.ColumnSnapshot col) ->
                    new SelectionKey(tableName, col.name(), null);
            case IndexNode(String tableName, CatalogSnapshot.IndexSnapshot idx) ->
                    new SelectionKey(tableName, null, idx.name());
            default -> null;
        };
    }

    private static String groupKey(String tableName, GroupKind kind) {
        return tableName + "::" + kind.name();
    }

    private static String memberKey(String tableName, String memberName) {
        return tableName + "::" + memberName;
    }

    private Node createEmptyPlaceholder() {
        Label title = new Label("No database connected");
        title.getStyleClass().add("placeholder-title");
        Label hint = new Label("Create a new database or open a MiniDB file (.db) to browse tables and indexes.");
        hint.getStyleClass().add("placeholder-subtitle");
        hint.setWrapText(true);
        hint.setMaxWidth(210);
        hint.setAlignment(Pos.CENTER);

        VBox box = new VBox(6, title, hint);
        box.setAlignment(Pos.CENTER);
        box.setPadding(new Insets(20));
        return box;
    }

    private record SelectionKey(String tableName, String columnName, String indexName) {
    }

    private static final class ExplorerTreeCell extends TreeCell<ExplorerNode> {

        @Override
        protected void updateItem(ExplorerNode item, boolean empty) {
            super.updateItem(item, empty);
            if (empty || item == null) {
                setText(null);
                setGraphic(null);
                setTooltip(null);
                return;
            }
            setText(null);
            switch (item) {
                case DatabaseNode(Path path, int tableCount) -> {
                    Label primary = new Label(StudioFormat.formatDatabaseName(path));
                    Label secondary = new Label("(" + tableCount + ")");
                    secondary.getStyleClass().add("tree-meta-text");
                    setGraphic(row(StudioIcons.databaseIcon(), primary, secondary));
                    setTooltip(new Tooltip(path.toString()));
                }
                case TableNode(CatalogSnapshot.TableSnapshot table) -> {
                    Label primary = new Label(table.name());
                    Label secondary = new Label("[" + table.columns().size() + " cols, " + table.indexes().size() + " idx]");
                    secondary.getStyleClass().add("tree-meta-text");
                    setGraphic(row(StudioIcons.tableIcon(), primary, secondary));
                    setTooltip(new Tooltip("Table " + table.name() + " (ID " + table.tableId() + ")"));
                }
                case GroupNode(String ignoredTable, GroupKind ignoredKind, String title) -> {
                    Label primary = new Label(title);
                    setGraphic(row(StudioIcons.folderIcon(), primary, null));
                    setTooltip(null);
                }
                case ColumnNode(String ignoredTable, CatalogSnapshot.ColumnSnapshot col) -> {
                    Label primary = new Label(col.name());
                    Label secondary = new Label(
                            StudioFormat.formatDataType(col) + " " + StudioFormat.formatNullability(col.nullable())
                    );
                    secondary.getStyleClass().add("tree-meta-text");
                    setGraphic(row(StudioIcons.columnIcon(col.nullable()), primary, secondary));
                    setTooltip(new Tooltip(col.name() + " : " + StudioFormat.formatDataType(col)
                            + " (" + StudioFormat.formatNullability(col.nullable()) + ")"));
                }
                case IndexNode(String ignoredTable, CatalogSnapshot.IndexSnapshot idx) -> {
                    Label primary = new Label(idx.name());
                    String suffix = idx.usable() ? "(" + idx.columnName() + ")" : "(" + idx.columnName() + " — unusable)";
                    Label secondary = new Label(suffix);
                    secondary.getStyleClass().add(idx.usable() ? "tree-meta-text" : "tree-warn-text");
                    setGraphic(row(StudioIcons.indexIcon(idx.usable()), primary, secondary));
                    setTooltip(new Tooltip("Index " + idx.name() + " on " + idx.columnName()
                            + " [" + idx.keyType() + ", root page " + idx.rootPageId() + "]"));
                }
                case NoticeNode(String text, boolean warning) -> {
                    Label label = new Label(text);
                    label.getStyleClass().add(warning ? "tree-warn-text" : "tree-meta-text");
                    setGraphic(warning ? row(StudioIcons.warningIcon(), label, null) : label);
                    setTooltip(null);
                }
            }
        }

        private static HBox row(Node icon, Label primary, Label secondary) {
            HBox box = secondary != null ? new HBox(6, icon, primary, secondary) : new HBox(6, icon, primary);
            box.setAlignment(Pos.CENTER_LEFT);
            return box;
        }
    }

    TreeView<ExplorerNode> getTreeView() {
        return treeView;
    }

    String getCountText() {
        return countLabel.getText();
    }
}
