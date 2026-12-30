package com.minidb.gui.ui;

import com.minidb.gui.session.CatalogSnapshot;
import com.minidb.gui.session.ScriptExecutionReport;
import com.minidb.gui.session.StatementOutcome;
import javafx.beans.property.ReadOnlyObjectWrapper;
import javafx.beans.property.ReadOnlyStringWrapper;
import javafx.collections.FXCollections;
import javafx.geometry.Insets;
import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.control.Button;
import javafx.scene.control.Label;
import javafx.scene.control.Tab;
import javafx.scene.control.TabPane;
import javafx.scene.control.TableCell;
import javafx.scene.control.TableColumn;
import javafx.scene.control.TableView;
import javafx.scene.control.Tooltip;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.VBox;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Tabbed query results viewer displaying {@link StatementOutcome.QueryOutcome} grids with column
 * metadata, SQL {@code NULL} distinction, numeric right-alignment, and DML/DDL affected-row summaries.
 */
public final class ResultsPane extends BorderPane {

    public record OutcomeSummaryRow(
            int statementNumber,
            String kind,
            String summary,
            String duration
    ) {
    }

    private final Label summaryLabel = new Label("No results yet");
    private final Label elapsedLabel = new Label();
    private final HBox topBar = new HBox(10);

    private final Label partialFailureLabel = new Label();
    private final Button viewMessagesButton = new Button("Execution Messages");
    private final HBox partialFailureBanner = new HBox(10);
    private final VBox topContainer = new VBox();

    private final TabPane resultTabs = new TabPane();
    private final VBox emptyPlaceholder = new VBox(6);

    private Runnable onViewMessages = () -> {};

    public ResultsPane() {
        getStyleClass().add("results-pane");

        summaryLabel.getStyleClass().add("section-header-title");
        elapsedLabel.getStyleClass().add("tree-meta-text");
        Region barSpacer = new Region();
        HBox.setHgrow(barSpacer, Priority.ALWAYS);
        topBar.getChildren().addAll(summaryLabel, barSpacer, elapsedLabel);
        topBar.setAlignment(Pos.CENTER_LEFT);
        topBar.getStyleClass().add("section-header");

        partialFailureLabel.getStyleClass().add("partial-failure-text");
        HBox.setHgrow(partialFailureLabel, Priority.ALWAYS);
        partialFailureLabel.setWrapText(true);
        viewMessagesButton.getStyleClass().add("toolbar-button");
        viewMessagesButton.setOnAction(e -> onViewMessages.run());

        partialFailureBanner.getChildren().addAll(
                StudioIcons.warningIcon(),
                partialFailureLabel,
                viewMessagesButton
        );
        partialFailureBanner.setAlignment(Pos.CENTER_LEFT);
        partialFailureBanner.getStyleClass().add("partial-failure-banner");
        partialFailureBanner.setVisible(false);
        partialFailureBanner.setManaged(false);

        topContainer.getChildren().addAll(topBar, partialFailureBanner);
        setTop(topContainer);

        resultTabs.getStyleClass().add("results-tab-pane");
        resultTabs.setTabClosingPolicy(TabPane.TabClosingPolicy.UNAVAILABLE);

        Label emptyTitle = new Label("No Query Results");
        emptyTitle.getStyleClass().add("placeholder-title");
        Label emptyHint = new Label("Execute a SELECT, DML, or DDL statement in the SQL Worksheet above.");
        emptyHint.getStyleClass().add("placeholder-subtitle");
        emptyPlaceholder.getChildren().addAll(emptyTitle, emptyHint);
        emptyPlaceholder.setAlignment(Pos.CENTER);
        emptyPlaceholder.setPadding(new Insets(24));

        setCenter(emptyPlaceholder);
    }

    public void setOnViewMessages(Runnable listener) {
        this.onViewMessages = Objects.requireNonNull(listener, "listener must not be null");
    }

    public void clearResults() {
        resultTabs.getTabs().clear();
        summaryLabel.setText("No results yet");
        elapsedLabel.setText("");
        hidePartialFailureBanner();
        setCenter(emptyPlaceholder);
    }

    /**
     * Renders completed outcomes from a {@link ScriptExecutionReport}, preserving earlier query
     * result tabs and DML summaries when a subsequent statement fails.
     */
    public void showReport(ScriptExecutionReport report) {
        Objects.requireNonNull(report, "report must not be null");
        List<StatementOutcome> outcomes = report.outcomes();
        if (outcomes.isEmpty()) {
            return;
        }

        List<Tab> tabs = new ArrayList<>();
        List<OutcomeSummaryRow> summaryRows = new ArrayList<>();
        int queryCount = 0;
        long totalQueryRows = 0;
        int dmlCount = 0;
        long totalAffectedRows = 0;
        int ddlCount = 0;

        for (int i = 0; i < outcomes.size(); i++) {
            StatementOutcome outcome = outcomes.get(i);
            int stmtNum = i + 1;
            switch (outcome) {
                case StatementOutcome.QueryOutcome q -> {
                    queryCount++;
                    int rowCount = q.grid().rowCount();
                    totalQueryRows += rowCount;
                    String title = "Result " + queryCount + " (" + rowCount + (rowCount == 1 ? " row)" : " rows)");
                    Tab tab = new Tab(title, buildQueryTabContent(q));
                    tab.setClosable(false);
                    tabs.add(tab);
                }
                case StatementOutcome.UpdateOutcome u -> {
                    dmlCount++;
                    totalAffectedRows += u.affectedRows();
                    summaryRows.add(new OutcomeSummaryRow(
                            stmtNum,
                            "DML",
                            u.affectedRows() + " row(s) affected",
                            StudioFormat.formatDuration(u.elapsedNanos())
                    ));
                }
                case StatementOutcome.DdlOutcome d -> {
                    ddlCount++;
                    summaryRows.add(new OutcomeSummaryRow(
                            stmtNum,
                            "DDL",
                            d.message(),
                            StudioFormat.formatDuration(d.elapsedNanos())
                    ));
                }
            }
        }

        if (!summaryRows.isEmpty()) {
            String title = dmlCount > 0
                    ? "Statement Outcomes (" + totalAffectedRows + " row(s) affected)"
                    : "Statement Outcomes";
            Tab summaryTab = new Tab(title, buildOutcomesTable(summaryRows));
            summaryTab.setClosable(false);
            tabs.add(summaryTab);
        }

        resultTabs.getTabs().setAll(tabs);
        if (!tabs.isEmpty()) {
            resultTabs.getSelectionModel().selectFirst();
        }
        setCenter(resultTabs);

        summaryLabel.setText(buildSummaryText(queryCount, totalQueryRows, dmlCount, totalAffectedRows, ddlCount));
        elapsedLabel.setText("Total: " + StudioFormat.formatDuration(report.totalElapsedNanos()));

        if (report.failure() != null) {
            StudioFormat.CategorizedError err = StudioFormat.categorizeError(report.failure());
            partialFailureLabel.setText(
                    "Preserved " + outcomes.size() + " earlier result(s); stopped at statement #"
                            + (outcomes.size() + 1) + " — " + err.formattedLine()
            );
            partialFailureBanner.setVisible(true);
            partialFailureBanner.setManaged(true);
        } else {
            hidePartialFailureBanner();
        }
    }

    private void hidePartialFailureBanner() {
        partialFailureBanner.setVisible(false);
        partialFailureBanner.setManaged(false);
        partialFailureLabel.setText("");
    }

    private Node buildQueryTabContent(StatementOutcome.QueryOutcome outcome) {
        StatementOutcome.ResultGridSnapshot grid = outcome.grid();

        TableView<List<String>> table = new TableView<>();
        table.getStyleClass().add("studio-table");
        table.setPlaceholder(new Label("Query returned 0 rows."));
        table.setColumnResizePolicy(
                grid.columnCount() <= 5
                        ? TableView.CONSTRAINED_RESIZE_POLICY_FLEX_LAST_COLUMN
                        : TableView.UNCONSTRAINED_RESIZE_POLICY
        );

        for (int c = 0; c < grid.columnCount(); c++) {
            final int colIdx = c;
            CatalogSnapshot.ColumnSnapshot colMeta = grid.columns().get(c);
            boolean numeric = StudioFormat.isNumericType(colMeta.type());

            TableColumn<List<String>, String> col = new TableColumn<>(colMeta.name());
            col.setMinWidth(95);
            col.setPrefWidth(numeric ? 115 : 150);
            col.setSortable(false);

            Label headerLabel = new Label(colMeta.name());
            headerLabel.setTooltip(new Tooltip(
                    colMeta.name() + " : " + StudioFormat.formatDataType(colMeta)
                            + " " + StudioFormat.formatNullability(colMeta.nullable())
            ));
            col.setText(null);
            col.setGraphic(headerLabel);

            col.setCellValueFactory(cellData -> {
                List<String> row = cellData.getValue();
                String val = colIdx < row.size() ? row.get(colIdx) : null;
                return new ReadOnlyObjectWrapper<>(val);
            });

            col.setCellFactory(column -> new ResultCell(numeric));
            table.getColumns().add(col);
        }

        table.setItems(FXCollections.observableArrayList(grid.rows()));

        Label gridMeta = new Label(
                grid.rowCount() + (grid.rowCount() == 1 ? " row" : " rows")
                        + " · " + grid.columnCount() + (grid.columnCount() == 1 ? " column" : " columns")
        );
        gridMeta.getStyleClass().add("tree-meta-text");
        Label gridTime = new Label(StudioFormat.formatDuration(outcome.elapsedNanos()));
        gridTime.getStyleClass().add("tree-meta-text");
        Region spacer = new Region();
        HBox.setHgrow(spacer, Priority.ALWAYS);

        HBox footer = new HBox(10, gridMeta, spacer, gridTime);
        footer.setAlignment(Pos.CENTER_LEFT);
        footer.getStyleClass().add("result-grid-footer");

        BorderPane pane = new BorderPane(table);
        pane.setBottom(footer);
        return pane;
    }

    private TableView<OutcomeSummaryRow> buildOutcomesTable(List<OutcomeSummaryRow> rows) {
        TableView<OutcomeSummaryRow> table = new TableView<>();
        table.getStyleClass().add("studio-table");
        table.setColumnResizePolicy(TableView.CONSTRAINED_RESIZE_POLICY_FLEX_LAST_COLUMN);

        TableColumn<OutcomeSummaryRow, Number> stmtCol = new TableColumn<>("#");
        stmtCol.setCellValueFactory(c -> new ReadOnlyObjectWrapper<>(c.getValue().statementNumber()));
        stmtCol.setMinWidth(44);
        stmtCol.setMaxWidth(54);
        stmtCol.setStyle("-fx-alignment: CENTER;");

        TableColumn<OutcomeSummaryRow, String> kindCol = new TableColumn<>("Type");
        kindCol.setCellValueFactory(c -> new ReadOnlyStringWrapper(c.getValue().kind()));
        kindCol.setMinWidth(70);
        kindCol.setMaxWidth(90);

        TableColumn<OutcomeSummaryRow, String> summaryCol = new TableColumn<>("Outcome");
        summaryCol.setCellValueFactory(c -> new ReadOnlyStringWrapper(c.getValue().summary()));
        summaryCol.setMinWidth(220);

        TableColumn<OutcomeSummaryRow, String> durationCol = new TableColumn<>("Duration");
        durationCol.setCellValueFactory(c -> new ReadOnlyStringWrapper(c.getValue().duration()));
        durationCol.setMinWidth(90);
        durationCol.setMaxWidth(120);
        durationCol.setStyle("-fx-alignment: CENTER-RIGHT;");

        table.getColumns().setAll(List.of(stmtCol, kindCol, summaryCol, durationCol));
        table.setItems(FXCollections.observableArrayList(rows));
        return table;
    }

    private static String buildSummaryText(
            int queryCount,
            long totalQueryRows,
            int dmlCount,
            long totalAffectedRows,
            int ddlCount
    ) {
        List<String> parts = new ArrayList<>();
        if (queryCount > 0) {
            parts.add(queryCount + (queryCount == 1 ? " result set" : " result sets")
                    + " (" + totalQueryRows + (totalQueryRows == 1 ? " row)" : " rows)"));
        }
        if (dmlCount > 0) {
            parts.add(totalAffectedRows + " row(s) affected");
        }
        if (ddlCount > 0) {
            parts.add(ddlCount + " DDL statement" + (ddlCount == 1 ? "" : "s"));
        }
        return String.join(" · ", parts);
    }

    private static final class ResultCell extends TableCell<List<String>, String> {

        private final boolean numeric;

        private ResultCell(boolean numeric) {
            this.numeric = numeric;
            setAlignment(numeric ? Pos.CENTER_RIGHT : Pos.CENTER_LEFT);
            if (numeric) {
                getStyleClass().add("numeric-cell");
            }
        }

        @Override
        protected void updateItem(String item, boolean empty) {
            super.updateItem(item, empty);
            getStyleClass().remove("null-cell");
            if (empty) {
                setText(null);
                setTooltip(null);
            } else if (item == null) {
                setText("NULL");
                getStyleClass().add("null-cell");
                setTooltip(new Tooltip("SQL NULL"));
            } else {
                setText(item);
                setTooltip(item.length() > 40 ? new Tooltip(item) : null);
            }
        }
    }

    TabPane getResultTabs() {
        return resultTabs;
    }

    String getSummaryText() {
        return summaryLabel.getText();
    }

    boolean isPartialFailureBannerVisible() {
        return partialFailureBanner.isVisible();
    }

    String getPartialFailureBannerText() {
        return partialFailureLabel.getText();
    }
}
