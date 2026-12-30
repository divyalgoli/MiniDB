package com.minidb.gui.ui;

import javafx.geometry.Orientation;
import javafx.geometry.Pos;
import javafx.scene.control.Button;
import javafx.scene.control.Label;
import javafx.scene.control.ProgressIndicator;
import javafx.scene.control.Separator;
import javafx.scene.control.TextArea;
import javafx.scene.control.ToolBar;
import javafx.scene.control.Tooltip;
import javafx.scene.input.KeyCode;
import javafx.scene.input.KeyEvent;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;

import java.util.Objects;
import java.util.function.Consumer;

/**
 * SQL editor pane providing single-statement execution, script execution, clearing,
 * and execution status feedback without direct engine calls.
 */
public final class SqlWorksheetPane extends BorderPane {

    private final Button runButton = new Button("Run");
    private final Button runScriptButton = new Button("Run Script");
    private final Button clearButton = new Button("Clear");
    private final ProgressIndicator runningIndicator = new ProgressIndicator();
    private final Label statusLabel = new Label("Connect to a database to execute SQL");
    private final Label shortcutHintLabel = new Label("Ctrl+Enter: Run · Ctrl+Shift+Enter: Script");
    private final TextArea editor = new TextArea();

    private Consumer<String> onRunStatement = sql -> {};
    private Consumer<String> onRunScript = sql -> {};

    private boolean databaseOpen;
    private boolean busy;

    public SqlWorksheetPane() {
        getStyleClass().add("worksheet-pane");
        setMinHeight(150);

        Label titleLabel = new Label("SQL WORKSHEET");
        titleLabel.getStyleClass().add("pane-header-title");

        runButton.setGraphic(StudioIcons.runIcon());
        runButton.getStyleClass().addAll("toolbar-button", "toolbar-button-primary");
        runButton.setTooltip(new Tooltip("Execute selected SQL, or entire worksheet, as one statement (Ctrl+Enter)"));

        runScriptButton.setGraphic(StudioIcons.runScriptIcon());
        runScriptButton.getStyleClass().add("toolbar-button");
        runScriptButton.setTooltip(new Tooltip("Execute entire worksheet as a SQL script (Ctrl+Shift+Enter)"));

        clearButton.setGraphic(StudioIcons.clearIcon());
        clearButton.getStyleClass().add("toolbar-button");
        clearButton.setTooltip(new Tooltip("Clear worksheet SQL"));

        runningIndicator.setPrefSize(14, 14);
        runningIndicator.setMaxSize(14, 14);
        runningIndicator.setVisible(false);
        runningIndicator.setManaged(false);

        statusLabel.getStyleClass().add("worksheet-status-label");
        shortcutHintLabel.getStyleClass().add("tree-meta-text");

        Region spacer = new Region();
        HBox.setHgrow(spacer, Priority.ALWAYS);

        ToolBar toolBar = new ToolBar(
                titleLabel,
                new Separator(Orientation.VERTICAL),
                runButton,
                runScriptButton,
                clearButton,
                new Separator(Orientation.VERTICAL),
                runningIndicator,
                statusLabel,
                spacer,
                shortcutHintLabel
        );
        toolBar.getStyleClass().add("worksheet-toolbar");
        setTop(toolBar);

        editor.getStyleClass().add("sql-editor");
        editor.setWrapText(false);
        editor.setPromptText(
                "-- Enter SQL statements terminated by ';'\n"
                        + "-- Ctrl+Enter runs selected SQL (or the full editor) as one statement.\n"
                        + "-- Ctrl+Shift+Enter runs the full worksheet as a multi-statement script."
        );

        editor.addEventFilter(KeyEvent.KEY_PRESSED, event -> {
            if (event.getCode() == KeyCode.ENTER && event.isShortcutDown()) {
                event.consume();
                if (event.isShiftDown()) {
                    triggerRunScript();
                } else {
                    triggerRun();
                }
            }
        });

        runButton.setOnAction(e -> triggerRun());
        runScriptButton.setOnAction(e -> triggerRunScript());
        clearButton.setOnAction(e -> clearEditor());

        setCenter(editor);
        setExecutionState(false, false, "Connect to a database to execute SQL");
    }

    public void setOnRunStatement(Consumer<String> listener) {
        this.onRunStatement = Objects.requireNonNull(listener, "listener must not be null");
    }

    public void setOnRunScript(Consumer<String> listener) {
        this.onRunScript = Objects.requireNonNull(listener, "listener must not be null");
    }

    public String getSqlText() {
        return editor.getText();
    }

    public void setSqlText(String sql) {
        editor.setText(sql != null ? sql : "");
    }

    public String resolveSingleStatementSql() {
        return StudioFormat.resolveSqlToExecute(editor.getText(), editor.getSelectedText());
    }

    public void selectSqlRange(int start, int end) {
        editor.selectRange(start, end);
    }

    public void focusEditor() {
        editor.requestFocus();
    }

    public void setExecutionState(boolean databaseOpen, boolean busy, String statusText) {
        this.databaseOpen = databaseOpen;
        this.busy = busy;
        runButton.setDisable(!databaseOpen || busy);
        runScriptButton.setDisable(!databaseOpen || busy);
        clearButton.setDisable(busy);
        runningIndicator.setVisible(busy);
        runningIndicator.setManaged(busy);
        if (statusText != null) {
            statusLabel.setText(statusText);
        }
    }

    void triggerRun() {
        if (!databaseOpen || busy) {
            return;
        }
        onRunStatement.accept(resolveSingleStatementSql());
    }

    void triggerRunScript() {
        if (!databaseOpen || busy) {
            return;
        }
        onRunScript.accept(editor.getText());
    }

    void clearEditor() {
        if (busy) {
            return;
        }
        editor.clear();
        editor.requestFocus();
    }

    boolean isRunDisabled() {
        return runButton.isDisabled();
    }

    boolean isRunScriptDisabled() {
        return runScriptButton.isDisabled();
    }

    String getStatusText() {
        return statusLabel.getText();
    }
}
