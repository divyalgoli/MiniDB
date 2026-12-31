package com.minidb.gui.ui;

import com.minidb.gui.session.CatalogSnapshot;
import com.minidb.gui.session.DatabaseSession;
import com.minidb.gui.session.QueryHistoryStore;
import com.minidb.gui.session.ScriptExecutionReport;
import javafx.application.Platform;
import javafx.geometry.Orientation;
import javafx.geometry.Pos;
import javafx.scene.control.Alert;
import javafx.scene.control.Button;
import javafx.scene.control.ButtonBar;
import javafx.scene.control.ButtonType;
import javafx.scene.control.Label;
import javafx.scene.control.Menu;
import javafx.scene.control.MenuBar;
import javafx.scene.control.MenuItem;
import javafx.scene.control.OverrunStyle;
import javafx.scene.control.ProgressIndicator;
import javafx.scene.control.Separator;
import javafx.scene.control.SeparatorMenuItem;
import javafx.scene.control.SplitPane;
import javafx.scene.control.Tab;
import javafx.scene.control.TabPane;
import javafx.scene.control.ToolBar;
import javafx.scene.control.Tooltip;
import javafx.scene.input.KeyCode;
import javafx.scene.input.KeyCodeCombination;
import javafx.scene.input.KeyCombination;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.VBox;
import javafx.stage.FileChooser;
import javafx.stage.Stage;
import javafx.stage.WindowEvent;

import java.io.File;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Primary desktop workbench window containing menu bar, toolbar, Database Explorer,
 * SQL Worksheet, Schema Inspector, Results Grid, Execution Messages, Query History, and status bar.
 */
public final class MainWindow extends BorderPane {

    static final String APP_VERSION = resolveAppVersion();

    private static String resolveAppVersion() {
        String jpackageVersion = System.getProperty("jpackage.app-version");
        if (jpackageVersion != null && !jpackageVersion.isBlank()) {
            return jpackageVersion.trim();
        }
        Package pkg = MainWindow.class.getPackage();
        if (pkg != null && pkg.getImplementationVersion() != null && !pkg.getImplementationVersion().isBlank()) {
            return pkg.getImplementationVersion().trim();
        }
        return "1.2.1";
    }

    @FunctionalInterface
    interface ActiveTxPrompter {
        Optional<Boolean> prompt(
                CatalogSnapshot.TransactionStatusSnapshot tx,
                String title,
                String rollbackButtonLabel,
                String failStopButtonLabel,
                String actionDescription
        );
    }

    @FunctionalInterface
    interface ErrorNotifier {
        void showError(String title, String header, Throwable throwable);
    }

    private final DatabaseSession session;
    private final Stage ownerStage;
    private final QueryHistoryStore historyStore = new QueryHistoryStore();

    private final ExplorerPane explorerPane = new ExplorerPane();
    private final SchemaInspectorPane schemaInspectorPane = new SchemaInspectorPane();
    private final SqlWorksheetPane sqlWorksheetPane = new SqlWorksheetPane();
    private final ResultsPane resultsPane = new ResultsPane();
    private final ExecutionMessagesPane executionMessagesPane = new ExecutionMessagesPane();
    private final QueryHistoryPane queryHistoryPane = new QueryHistoryPane(historyStore);

    private final TabPane workspaceTabs = new TabPane();
    private final Tab schemaTab = new Tab("Schema Inspector", schemaInspectorPane);
    private final Tab resultsTab = new Tab("Results", resultsPane);
    private final Tab messagesTab = new Tab("Execution Messages", executionMessagesPane);
    private final Tab historyTab = new Tab("Query History", queryHistoryPane);

    private final MenuItem newMenuItem = new MenuItem("New Database...");
    private final MenuItem openMenuItem = new MenuItem("Open Database...");
    private final MenuItem closeMenuItem = new MenuItem("Close Database");
    private final MenuItem exitMenuItem = new MenuItem("Exit");
    private final MenuItem refreshMenuItem = new MenuItem("Refresh Metadata");
    private final MenuItem rollbackMenuItem = new MenuItem("Rollback Transaction");
    private final MenuItem runStatementMenuItem = new MenuItem("Run Statement");
    private final MenuItem runScriptMenuItem = new MenuItem("Run Script");
    private final MenuItem clearWorksheetMenuItem = new MenuItem("Clear Worksheet");
    private final MenuItem focusWorksheetMenuItem = new MenuItem("Focus SQL Worksheet");
    private final MenuItem viewSchemaMenuItem = new MenuItem("Schema Inspector");
    private final MenuItem viewResultsMenuItem = new MenuItem("Results");
    private final MenuItem viewMessagesMenuItem = new MenuItem("Execution Messages");
    private final MenuItem viewHistoryMenuItem = new MenuItem("Query History");
    private final MenuItem aboutMenuItem = new MenuItem("About MiniDB Studio");

    private final Button newButton = new Button("New Database");
    private final Button openButton = new Button("Open Database");
    private final Button closeButton = new Button("Close");
    private final Button refreshButton = new Button("Refresh");
    private final Button rollbackButton = new Button("Rollback TX");
    private final Label toolbarDbChip = new Label("No Database");

    private final ProgressIndicator statusBusyIndicator = new ProgressIndicator();
    private final Label connectionBadge = new Label("Disconnected");
    private final Label pathStatusLabel = new Label("Path: —");
    private final Label txBadge = new Label("TX: None");
    private final Label statusMessageLabel = new Label("Ready");
    private final Label versionBadge = new Label("v" + APP_VERSION);

    private CatalogSnapshot currentCatalog = CatalogSnapshot.closed();
    private File lastDirectory;
    private boolean busy;
    private boolean exitCheckInFlight;
    private boolean exiting;
    private boolean suppressTabAutoSwitch;
    private ActiveTxPrompter activeTxPrompter = this::confirmActiveTransactionAction;
    private ErrorNotifier errorNotifier = this::showError;

    public MainWindow(DatabaseSession session, Stage ownerStage) {
        this.session = Objects.requireNonNull(session, "session must not be null");
        this.ownerStage = Objects.requireNonNull(ownerStage, "ownerStage must not be null");
        this.queryHistoryPane.setOwnerWindow(ownerStage);

        buildTopChrome();
        buildCenterSplitPane();
        buildStatusBar();
        wireEvents();
        applyCatalogOnFxThread(CatalogSnapshot.closed());
    }

    /**
     * Applies an updated {@link CatalogSnapshot} to Explorer, Schema Inspector, and status chrome.
     * Safe to invoke from any thread.
     */
    public void applyCatalogSnapshot(CatalogSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot must not be null");
        if (Platform.isFxApplicationThread()) {
            applyCatalogOnFxThread(snapshot);
        } else {
            Platform.runLater(() -> applyCatalogOnFxThread(snapshot));
        }
    }

    /**
     * Requests an asynchronous metadata refresh through {@link DatabaseSession}.
     */
    public void refreshMetadata() {
        if (busy || exiting || !currentCatalog.databaseOpen()) {
            return;
        }
        setBusy(true, "Refreshing catalog metadata...");
        session.refreshMetadata().whenComplete((snapshot, error) -> Platform.runLater(() -> {
            setBusy(false, null);
            if (error != null) {
                showError("Refresh Failed", "Could not read catalog metadata.", error);
                statusMessageLabel.setText("Metadata refresh failed");
                return;
            }
            applyCatalogOnFxThread(snapshot);
            int count = snapshot.tables().size();
            statusMessageLabel.setText("Metadata refreshed (" + count + (count == 1 ? " table)" : " tables)"));
        }));
    }

    /**
     * Intercepts stage close so active transactions are handled explicitly without implicit commit.
     */
    public void handleWindowCloseRequest(WindowEvent event) {
        event.consume();
        requestApplicationExit();
    }

    private void buildTopChrome() {
        newMenuItem.setAccelerator(new KeyCodeCombination(KeyCode.N, KeyCombination.SHORTCUT_DOWN));
        openMenuItem.setAccelerator(new KeyCodeCombination(KeyCode.O, KeyCombination.SHORTCUT_DOWN));
        closeMenuItem.setAccelerator(new KeyCodeCombination(KeyCode.W, KeyCombination.SHORTCUT_DOWN));
        refreshMenuItem.setAccelerator(new KeyCodeCombination(KeyCode.F5));
        focusWorksheetMenuItem.setAccelerator(new KeyCodeCombination(KeyCode.E, KeyCombination.SHORTCUT_DOWN));
        viewSchemaMenuItem.setAccelerator(new KeyCodeCombination(KeyCode.DIGIT1, KeyCombination.SHORTCUT_DOWN));
        viewResultsMenuItem.setAccelerator(new KeyCodeCombination(KeyCode.DIGIT2, KeyCombination.SHORTCUT_DOWN));
        viewMessagesMenuItem.setAccelerator(new KeyCodeCombination(KeyCode.DIGIT3, KeyCombination.SHORTCUT_DOWN));
        viewHistoryMenuItem.setAccelerator(new KeyCodeCombination(KeyCode.DIGIT4, KeyCombination.SHORTCUT_DOWN));

        Menu fileMenu = new Menu("File");
        fileMenu.getItems().addAll(
                newMenuItem,
                openMenuItem,
                closeMenuItem,
                new SeparatorMenuItem(),
                exitMenuItem
        );

        Menu databaseMenu = new Menu("Database");
        databaseMenu.getItems().addAll(refreshMenuItem, rollbackMenuItem);

        Menu worksheetMenu = new Menu("Worksheet");
        worksheetMenu.getItems().addAll(
                runStatementMenuItem,
                runScriptMenuItem,
                new SeparatorMenuItem(),
                clearWorksheetMenuItem,
                focusWorksheetMenuItem
        );

        Menu viewMenu = new Menu("View");
        viewMenu.getItems().addAll(viewSchemaMenuItem, viewResultsMenuItem, viewMessagesMenuItem, viewHistoryMenuItem);

        Menu helpMenu = new Menu("Help");
        helpMenu.getItems().add(aboutMenuItem);

        MenuBar menuBar = new MenuBar(fileMenu, databaseMenu, worksheetMenu, viewMenu, helpMenu);

        newButton.setGraphic(StudioIcons.newDatabaseIcon());
        newButton.getStyleClass().add("toolbar-button");
        newButton.setTooltip(new Tooltip("Create a new MiniDB database file (Ctrl+N)"));

        openButton.setGraphic(StudioIcons.openIcon());
        openButton.getStyleClass().addAll("toolbar-button", "toolbar-button-primary");
        openButton.setTooltip(new Tooltip("Open or switch a MiniDB database file (Ctrl+O)"));

        closeButton.setGraphic(StudioIcons.closeIcon());
        closeButton.getStyleClass().add("toolbar-button");
        closeButton.setTooltip(new Tooltip("Close the active database (Ctrl+W)"));

        refreshButton.setGraphic(StudioIcons.refreshIcon());
        refreshButton.getStyleClass().add("toolbar-button");
        refreshButton.setTooltip(new Tooltip("Refresh Explorer and Schema Inspector (F5)"));

        rollbackButton.setGraphic(StudioIcons.rollbackIcon());
        rollbackButton.getStyleClass().addAll("toolbar-button", "toolbar-button-warn");
        rollbackButton.setTooltip(new Tooltip("Roll back the active transaction"));

        Region spacer = new Region();
        HBox.setHgrow(spacer, Priority.ALWAYS);

        toolbarDbChip.getStyleClass().add("toolbar-db-chip");
        toolbarDbChip.setTooltip(new Tooltip("Active database file"));

        ToolBar toolBar = new ToolBar(
                newButton,
                openButton,
                closeButton,
                new Separator(Orientation.VERTICAL),
                refreshButton,
                rollbackButton,
                spacer,
                toolbarDbChip
        );
        toolBar.getStyleClass().add("studio-toolbar");

        setTop(new VBox(menuBar, toolBar));
    }

    private void buildCenterSplitPane() {
        schemaTab.setClosable(false);
        schemaTab.setGraphic(StudioIcons.schemaIcon());
        resultsTab.setClosable(false);
        resultsTab.setGraphic(StudioIcons.resultsIcon());
        messagesTab.setClosable(false);
        messagesTab.setGraphic(StudioIcons.messagesIcon());
        historyTab.setClosable(false);
        historyTab.setGraphic(StudioIcons.historyIcon());

        workspaceTabs.getTabs().setAll(schemaTab, resultsTab, messagesTab, historyTab);
        workspaceTabs.getStyleClass().add("workspace-tabs");
        workspaceTabs.setTabClosingPolicy(TabPane.TabClosingPolicy.UNAVAILABLE);
        workspaceTabs.setMinHeight(180);

        SplitPane rightSplit = new SplitPane(sqlWorksheetPane, workspaceTabs);
        rightSplit.setOrientation(Orientation.VERTICAL);
        rightSplit.setDividerPositions(0.42);
        rightSplit.setMinWidth(460);

        SplitPane mainSplit = new SplitPane(explorerPane, rightSplit);
        mainSplit.setOrientation(Orientation.HORIZONTAL);
        mainSplit.setDividerPositions(0.25);
        SplitPane.setResizableWithParent(explorerPane, false);
        setCenter(mainSplit);
    }

    private void buildStatusBar() {
        connectionBadge.getStyleClass().add("status-badge-disconnected");
        pathStatusLabel.getStyleClass().add("status-segment");
        pathStatusLabel.setMinWidth(120);
        pathStatusLabel.setMaxWidth(440);
        pathStatusLabel.setTextOverrun(OverrunStyle.LEADING_ELLIPSIS);
        txBadge.getStyleClass().add("status-badge-disconnected");

        statusBusyIndicator.setPrefSize(13, 13);
        statusBusyIndicator.setMaxSize(13, 13);
        statusBusyIndicator.setVisible(false);
        statusBusyIndicator.setManaged(false);
        statusMessageLabel.getStyleClass().add("status-segment");
        versionBadge.getStyleClass().add("status-version");
        versionBadge.setTooltip(new Tooltip("MiniDB Studio " + APP_VERSION));

        Region spacer = new Region();
        HBox.setHgrow(spacer, Priority.ALWAYS);

        HBox statusBar = new HBox(
                10,
                connectionBadge,
                new Separator(Orientation.VERTICAL),
                pathStatusLabel,
                new Separator(Orientation.VERTICAL),
                txBadge,
                spacer,
                statusBusyIndicator,
                statusMessageLabel,
                new Separator(Orientation.VERTICAL),
                versionBadge
        );
        statusBar.setAlignment(Pos.CENTER_LEFT);
        statusBar.getStyleClass().add("status-bar");
        setBottom(statusBar);
    }

    private void wireEvents() {
        newMenuItem.setOnAction(e -> requestNewDatabase());
        newButton.setOnAction(e -> requestNewDatabase());

        openMenuItem.setOnAction(e -> requestOpenDatabase());
        openButton.setOnAction(e -> requestOpenDatabase());

        closeMenuItem.setOnAction(e -> requestCloseDatabase());
        closeButton.setOnAction(e -> requestCloseDatabase());

        refreshMenuItem.setOnAction(e -> refreshMetadata());
        refreshButton.setOnAction(e -> refreshMetadata());

        rollbackMenuItem.setOnAction(e -> requestRollbackTransaction());
        rollbackButton.setOnAction(e -> requestRollbackTransaction());

        exitMenuItem.setOnAction(e -> requestApplicationExit());

        runStatementMenuItem.setOnAction(e -> sqlWorksheetPane.triggerRun());
        runScriptMenuItem.setOnAction(e -> sqlWorksheetPane.triggerRunScript());
        clearWorksheetMenuItem.setOnAction(e -> sqlWorksheetPane.clearEditor());
        focusWorksheetMenuItem.setOnAction(e -> sqlWorksheetPane.focusEditor());

        viewSchemaMenuItem.setOnAction(e -> workspaceTabs.getSelectionModel().select(schemaTab));
        viewResultsMenuItem.setOnAction(e -> workspaceTabs.getSelectionModel().select(resultsTab));
        viewMessagesMenuItem.setOnAction(e -> workspaceTabs.getSelectionModel().select(messagesTab));
        viewHistoryMenuItem.setOnAction(e -> workspaceTabs.getSelectionModel().select(historyTab));
        aboutMenuItem.setOnAction(e -> showAboutDialog());

        sqlWorksheetPane.setOnRunStatement(sql -> executeSqlAsync(sql, false));
        sqlWorksheetPane.setOnRunScript(sql -> executeSqlAsync(sql, true));
        resultsPane.setOnViewMessages(() -> workspaceTabs.getSelectionModel().select(messagesTab));

        queryHistoryPane.setOnLoadEntry(entry -> {
            sqlWorksheetPane.setSqlText(entry.sql());
            sqlWorksheetPane.focusEditor();
            String msg = "Loaded history entry #" + entry.number() + " into worksheet (not executed)";
            statusMessageLabel.setText(msg);
            sqlWorksheetPane.setExecutionState(currentCatalog.databaseOpen(), busy || exiting, msg);
        });

        explorerPane.setOnSelectionChanged(selection -> {
            schemaInspectorPane.inspect(currentCatalog, selection);
            if (!suppressTabAutoSwitch && selection.table() != null) {
                workspaceTabs.getSelectionModel().select(schemaTab);
            }
        });
    }

    CompletableFuture<ScriptExecutionReport> executeSqlAsync(String sql, boolean scriptMode) {
        if (busy || exiting || !currentCatalog.databaseOpen()) {
            return CompletableFuture.completedFuture(null);
        }
        if (sql == null || sql.isBlank()) {
            String hint = "Nothing to execute — enter SQL in the worksheet.";
            executionMessagesPane.appendInfo(hint);
            statusMessageLabel.setText(hint);
            sqlWorksheetPane.setExecutionState(true, false, hint);
            workspaceTabs.getSelectionModel().select(messagesTab);
            return CompletableFuture.completedFuture(null);
        }

        CatalogSnapshot.TransactionStatusSnapshot previousTx = currentCatalog.transaction();
        String activeMessage = scriptMode ? "Executing script..." : "Executing statement...";
        setBusy(true, activeMessage);
        sqlWorksheetPane.setExecutionState(true, true, activeMessage);

        CompletableFuture<ScriptExecutionReport> future = scriptMode
                ? session.executeScript(sql)
                : session.executeStatementReport(sql);

        CompletableFuture<ScriptExecutionReport> uiHandled = new CompletableFuture<>();
        future.whenComplete((report, error) -> Platform.runLater(() -> {
            setBusy(false, null);
            if (error != null) {
                historyStore.record(sql, false);
                queryHistoryPane.refresh();
                executionMessagesPane.appendError(error, null);
                statusMessageLabel.setText(StudioFormat.categorizeError(error).formattedLine());
                sqlWorksheetPane.setExecutionState(currentCatalog.databaseOpen(), false, "Execution failed");
                workspaceTabs.getSelectionModel().select(messagesTab);
                uiHandled.completeExceptionally(error);
                return;
            }

            historyStore.record(sql, report.isSuccess());
            queryHistoryPane.refresh();
            applyCatalogOnFxThread(report.catalog());
            executionMessagesPane.recordExecutionReport(report, scriptMode, previousTx);

            if (!report.outcomes().isEmpty()) {
                resultsPane.showReport(report);
                workspaceTabs.getSelectionModel().select(resultsTab);
            } else if (report.failure() != null) {
                workspaceTabs.getSelectionModel().select(messagesTab);
            }

            String summary = formatExecutionSummary(report);
            statusMessageLabel.setText(summary);
            sqlWorksheetPane.setExecutionState(report.catalog().databaseOpen(), false, summary);
            uiHandled.complete(report);
        }));
        return uiHandled;
    }

    private static String formatExecutionSummary(ScriptExecutionReport report) {
        String dur = StudioFormat.formatDuration(report.totalElapsedNanos());
        if (report.failure() != null) {
            StudioFormat.CategorizedError err = StudioFormat.categorizeError(report.failure());
            return report.outcomes().isEmpty()
                    ? err.category() + " Error (" + dur + ")"
                    : "Stopped on " + err.category() + " Error after " + report.outcomes().size() + " outcome(s) (" + dur + ")";
        }
        return "Completed " + report.outcomes().size()
                + (report.outcomes().size() == 1 ? " statement" : " statements")
                + " in " + dur;
    }

    private void requestNewDatabase() {
        if (busy || exiting) {
            return;
        }
        FileChooser chooser = createDatabaseChooser("New MiniDB Database");
        chooser.setInitialFileName("minidb_database.db");

        File selected = chooser.showSaveDialog(ownerStage);
        if (selected == null) {
            return;
        }
        if (selected.getParentFile() != null && selected.getParentFile().isDirectory()) {
            lastDirectory = selected.getParentFile();
        }
        Path rawPath = selected.toPath().toAbsolutePath().normalize();
        Path targetPath = ensureDbExtension(rawPath);
        if (Files.exists(targetPath) || sidecarExists(targetPath)) {
            errorNotifier.showError(
                    "Database Already Exists",
                    "Cannot overwrite an existing database or WAL/lock file:\n" + targetPath,
                    null
            );
            return;
        }
        createDatabaseAsync(targetPath);
    }

    private void requestOpenDatabase() {
        if (busy || exiting) {
            return;
        }
        FileChooser chooser = createDatabaseChooser("Open MiniDB Database");

        File selected = chooser.showOpenDialog(ownerStage);
        if (selected == null) {
            return;
        }
        if (selected.getParentFile() != null && selected.getParentFile().isDirectory()) {
            lastDirectory = selected.getParentFile();
        }
        Path targetPath = selected.toPath().toAbsolutePath().normalize();
        if (!Files.exists(targetPath) || Files.isDirectory(targetPath)) {
            errorNotifier.showError(
                    "Invalid Database File",
                    "Selected path is not an existing file:\n" + targetPath,
                    null
            );
            return;
        }
        openOrSwitchDatabaseAsync(targetPath);
    }

    private FileChooser createDatabaseChooser(String title) {
        FileChooser chooser = new FileChooser();
        chooser.setTitle(title);
        chooser.getExtensionFilters().addAll(
                new FileChooser.ExtensionFilter("MiniDB Database Files (*.db)", "*.db"),
                new FileChooser.ExtensionFilter("All Files (*.*)", "*.*")
        );
        File initialDir = (lastDirectory != null && lastDirectory.isDirectory())
                ? lastDirectory
                : defaultUserDatabaseDirectory();
        if (initialDir != null && initialDir.isDirectory()) {
            chooser.setInitialDirectory(initialDir);
        }
        return chooser;
    }

    private static File defaultUserDatabaseDirectory() {
        String userHome = System.getProperty("user.home");
        if (userHome == null || userHome.isBlank()) {
            return null;
        }
        Path home = Path.of(userHome);
        Path docs = home.resolve("Documents");
        if (Files.isDirectory(docs)) {
            return docs.toFile();
        }
        return Files.isDirectory(home) ? home.toFile() : null;
    }

    private static Path ensureDbExtension(Path path) {
        Path fileName = path.getFileName();
        if (fileName == null) {
            return path;
        }
        String name = fileName.toString();
        if (!name.contains(".") && !name.isBlank()) {
            return path.resolveSibling(name + ".db");
        }
        return path;
    }

    private static boolean sidecarExists(Path dbPath) {
        Path fileName = dbPath.getFileName();
        if (fileName == null) {
            return false;
        }
        Path walPath = com.minidb.tx.LogManager.walPathForDatabase(dbPath);
        Path lockPath = dbPath.resolveSibling(fileName + ".lock");
        return Files.exists(walPath) || Files.exists(lockPath);
    }

    CompletableFuture<CatalogSnapshot.OpenResult> createDatabaseAsync(Path targetPath) {
        if (busy || exiting) {
            return CompletableFuture.completedFuture(null);
        }
        Objects.requireNonNull(targetPath, "targetPath must not be null");
        Path normalized = targetPath.toAbsolutePath().normalize();
        if (Files.exists(normalized) || sidecarExists(normalized)) {
            FileAlreadyExistsException existsEx = new FileAlreadyExistsException(
                    normalized.toString(),
                    null,
                    "Cannot overwrite an existing database, WAL, or lock file"
            );
            statusMessageLabel.setText("Database creation cancelled — target already exists");
            errorNotifier.showError(
                    "Database Already Exists",
                    "Cannot create a new database over an existing database, WAL, or lock file:\n" + normalized,
                    existsEx
            );
            return CompletableFuture.failedFuture(existsEx);
        }
        Path parent = normalized.getParent();
        if (parent == null || !Files.isDirectory(parent)) {
            IllegalArgumentException invalidDirEx = new IllegalArgumentException(
                    "Target directory does not exist: " + parent
            );
            statusMessageLabel.setText("Invalid target directory");
            errorNotifier.showError(
                    "Invalid Database Path",
                    "Target folder does not exist:\n" + normalized,
                    invalidDirEx
            );
            return CompletableFuture.failedFuture(invalidDirEx);
        }
        return transitionDatabaseWithActiveTxCheck(normalized, true);
    }

    CompletableFuture<CatalogSnapshot.OpenResult> openOrSwitchDatabaseAsync(Path targetPath) {
        if (busy || exiting) {
            return CompletableFuture.completedFuture(null);
        }
        if (currentCatalog.databaseOpen() && targetPath.equals(currentCatalog.databasePath())) {
            statusMessageLabel.setText("Already connected to " + StudioFormat.formatDatabaseName(targetPath));
            refreshMetadata();
            return CompletableFuture.completedFuture(null);
        }
        return transitionDatabaseWithActiveTxCheck(targetPath, false);
    }

    private CompletableFuture<CatalogSnapshot.OpenResult> transitionDatabaseWithActiveTxCheck(
            Path targetPath,
            boolean createNew
    ) {
        if (!currentCatalog.databaseOpen()) {
            return performDatabaseTransition(targetPath, false, createNew);
        }

        CompletableFuture<CatalogSnapshot.OpenResult> resultFuture = new CompletableFuture<>();
        setBusy(true, "Checking active transaction...");
        session.getTransactionStatus().whenComplete((tx, error) -> Platform.runLater(() -> {
            if (error != null) {
                setBusy(false, null);
                errorNotifier.showError(
                        "Transaction Check Failed",
                        "Cannot inspect transaction state before switching.",
                        error
                );
                resultFuture.completeExceptionally(error);
                return;
            }
            if (tx.active()) {
                String actionLabel = createNew ? "Creating " : "Switching to ";
                String dialogTitle = createNew ? "Create New Database" : "Switch Database";
                String rollbackBtn = createNew ? "Rollback & Create" : "Rollback & Switch";
                String failStopBtn = createNew ? "Close Without Commit & Create" : "Close Without Commit & Switch";
                Optional<Boolean> rollbackChoice = activeTxPrompter.prompt(
                        tx,
                        dialogTitle,
                        rollbackBtn,
                        failStopBtn,
                        actionLabel + StudioFormat.formatDatabaseName(targetPath)
                                + " will close the current database without committing."
                );
                if (rollbackChoice.isEmpty()) {
                    setBusy(false, createNew ? "Database creation cancelled" : "Database switch cancelled");
                    resultFuture.complete(null);
                    return;
                }
                performDatabaseTransition(targetPath, rollbackChoice.get(), createNew).whenComplete((openRes, err) -> {
                    if (err != null) {
                        resultFuture.completeExceptionally(err);
                    } else {
                        resultFuture.complete(openRes);
                    }
                });
            } else {
                performDatabaseTransition(targetPath, false, createNew).whenComplete((openRes, err) -> {
                    if (err != null) {
                        resultFuture.completeExceptionally(err);
                    } else {
                        resultFuture.complete(openRes);
                    }
                });
            }
        }));
        return resultFuture;
    }

    private CompletableFuture<CatalogSnapshot.OpenResult> performDatabaseTransition(
            Path targetPath,
            boolean rollbackActiveTx,
            boolean createNew
    ) {
        String name = StudioFormat.formatDatabaseName(targetPath);
        setBusy(true, (createNew ? "Creating " : "Opening ") + name + "...");
        CompletableFuture<CatalogSnapshot.OpenResult> resultFuture = new CompletableFuture<>();
        CompletableFuture<CatalogSnapshot.OpenResult> sessionCall = createNew
                ? session.createDatabase(targetPath, rollbackActiveTx)
                : session.switchDatabase(targetPath, rollbackActiveTx);

        sessionCall.whenComplete((openResult, error) -> Platform.runLater(() -> {
            if (error != null) {
                // Re-sync UI state in case the previous database was closed before the new open/create failed.
                session.refreshMetadata().whenComplete((snapshot, refreshErr) -> Platform.runLater(() -> {
                    setBusy(false, null);
                    CatalogSnapshot resolved = refreshErr == null ? snapshot : CatalogSnapshot.closed();
                    if (!resolved.databaseOpen()) {
                        resultsPane.clearResults();
                        workspaceTabs.getSelectionModel().select(schemaTab);
                    }
                    applyCatalogOnFxThread(resolved);
                    statusMessageLabel.setText((createNew ? "Failed to create " : "Failed to open ") + name);
                    errorNotifier.showError(
                            createNew ? "Create Database Failed" : "Open Database Failed",
                            (createNew ? "Could not create database:\n" : "Could not open database:\n") + targetPath,
                            error
                    );
                    resultFuture.completeExceptionally(error);
                }));
                return;
            }
            setBusy(false, null);
            resultsPane.clearResults();
            applyCatalogOnFxThread(openResult.catalog());
            workspaceTabs.getSelectionModel().select(schemaTab);
            String status = createNew
                    ? "Created " + name + " (0 tables)"
                    : StudioFormat.formatOpenStatus(openResult);
            statusMessageLabel.setText(status);
            executionMessagesPane.appendInfo(status);
            resultFuture.complete(openResult);
        }));
        return resultFuture;
    }

    private void requestCloseDatabase() {
        closeDatabaseWithPromptAsync();
    }

    CompletableFuture<Boolean> closeDatabaseWithPromptAsync() {
        if (busy || exiting || !currentCatalog.databaseOpen()) {
            return CompletableFuture.completedFuture(false);
        }
        CompletableFuture<Boolean> resultFuture = new CompletableFuture<>();
        setBusy(true, "Checking active transaction...");
        session.getTransactionStatus().whenComplete((tx, error) -> Platform.runLater(() -> {
            if (error != null) {
                setBusy(false, null);
                showError("Transaction Check Failed", "Cannot inspect transaction state before closing.", error);
                resultFuture.completeExceptionally(error);
                return;
            }
            boolean rollback = false;
            if (tx.active()) {
                Optional<Boolean> rollbackChoice = activeTxPrompter.prompt(
                        tx,
                        "Close Database",
                        "Rollback & Close",
                        "Close Without Commit",
                        "Closing the database will discard uncommitted changes."
                );
                if (rollbackChoice.isEmpty()) {
                    setBusy(false, "Close cancelled");
                    resultFuture.complete(false);
                    return;
                }
                rollback = rollbackChoice.get();
            }
            performCloseDatabase(rollback).whenComplete((ignored, closeErr) -> {
                if (closeErr != null) {
                    resultFuture.completeExceptionally(closeErr);
                } else {
                    resultFuture.complete(true);
                }
            });
        }));
        return resultFuture;
    }

    private CompletableFuture<Void> performCloseDatabase(boolean rollbackActiveTx) {
        setBusy(true, "Closing database...");
        CompletableFuture<Void> resultFuture = new CompletableFuture<>();
        session.closeDatabase(rollbackActiveTx).whenComplete((ignored, error) -> Platform.runLater(() -> {
            if (error != null) {
                session.refreshMetadata().whenComplete((snapshot, refreshErr) -> Platform.runLater(() -> {
                    setBusy(false, null);
                    applyCatalogOnFxThread(refreshErr == null ? snapshot : CatalogSnapshot.closed());
                    statusMessageLabel.setText("Close database failed");
                    showError("Close Database Failed", "Could not close the current database cleanly.", error);
                    resultFuture.completeExceptionally(error);
                }));
                return;
            }
            setBusy(false, null);
            applyCatalogOnFxThread(CatalogSnapshot.closed());
            resultsPane.clearResults();
            workspaceTabs.getSelectionModel().select(schemaTab);
            statusMessageLabel.setText("Database closed");
            executionMessagesPane.appendInfo("Database closed.");
            resultFuture.complete(null);
        }));
        return resultFuture;
    }

    private void requestRollbackTransaction() {
        if (busy || exiting || !currentCatalog.databaseOpen()) {
            return;
        }
        CatalogSnapshot.TransactionStatusSnapshot tx = currentCatalog.transaction();
        if (!tx.active() || tx.failStop()) {
            return;
        }
        Alert confirm = new Alert(Alert.AlertType.CONFIRMATION);
        confirm.initOwner(ownerStage);
        confirm.setTitle("Rollback Transaction");
        confirm.setHeaderText("Roll back active transaction #" + tx.transactionId() + "?");
        confirm.setContentText("All uncommitted modifications in this transaction will be undone.");
        ButtonType rollbackBtn = new ButtonType("Rollback", ButtonBar.ButtonData.OK_DONE);
        confirm.getButtonTypes().setAll(rollbackBtn, ButtonType.CANCEL);

        Optional<ButtonType> choice = confirm.showAndWait();
        if (choice.isEmpty() || choice.get() != rollbackBtn) {
            return;
        }

        setBusy(true, "Rolling back transaction #" + tx.transactionId() + "...");
        session.rollbackTransaction().whenComplete((snapshot, error) -> Platform.runLater(() -> {
            setBusy(false, null);
            if (error != null) {
                session.refreshMetadata().whenComplete((refreshed, refreshErr) -> Platform.runLater(() -> {
                    if (refreshErr == null) {
                        applyCatalogOnFxThread(refreshed);
                    }
                    statusMessageLabel.setText("Rollback failed");
                    showError("Rollback Failed", "Failed to roll back the active transaction.", error);
                }));
                return;
            }
            CatalogSnapshot.TransactionStatusSnapshot prevTx = currentCatalog.transaction();
            applyCatalogOnFxThread(snapshot);
            String msg = "Rolled back transaction #" + tx.transactionId();
            statusMessageLabel.setText(msg);
            executionMessagesPane.recordTransactionChangeIfNeeded(prevTx, snapshot.transaction());
        }));
    }

    private void requestApplicationExit() {
        requestApplicationExitAsync(Platform::exit);
    }

    CompletableFuture<Boolean> requestApplicationExitAsync(Runnable onExitConfirmed) {
        if (exiting || exitCheckInFlight) {
            return CompletableFuture.completedFuture(false);
        }
        if (!currentCatalog.databaseOpen()) {
            exiting = true;
            updateActionEnablement();
            CompletableFuture<Boolean> done = new CompletableFuture<>();
            session.shutdown(false).whenComplete((ignored, error) -> Platform.runLater(() -> {
                onExitConfirmed.run();
                done.complete(true);
            }));
            return done;
        }
        exitCheckInFlight = true;
        setBusy(true, "Checking active transaction before exit...");
        CompletableFuture<Boolean> done = new CompletableFuture<>();
        session.getTransactionStatus().whenComplete((tx, error) -> Platform.runLater(() -> {
            boolean rollback = false;
            if (error == null && tx.active()) {
                Optional<Boolean> rollbackChoice = activeTxPrompter.prompt(
                        tx,
                        "Exit MiniDB Studio",
                        "Rollback & Exit",
                        "Close Without Commit & Exit",
                        "Exiting now will close the database without committing uncommitted work."
                );
                if (rollbackChoice.isEmpty()) {
                    exitCheckInFlight = false;
                    setBusy(false, "Exit cancelled");
                    done.complete(false);
                    return;
                }
                rollback = rollbackChoice.get();
            } else if (error != null) {
                Alert errConfirm = new Alert(Alert.AlertType.CONFIRMATION);
                errConfirm.initOwner(ownerStage);
                errConfirm.setTitle("Exit MiniDB Studio");
                errConfirm.setHeaderText("Could not verify transaction state.");
                errConfirm.setContentText("Force shutdown and exit without committing?");
                ButtonType exitBtn = new ButtonType("Exit", ButtonBar.ButtonData.OK_DONE);
                errConfirm.getButtonTypes().setAll(exitBtn, ButtonType.CANCEL);
                if (errConfirm.showAndWait().orElse(ButtonType.CANCEL) != exitBtn) {
                    exitCheckInFlight = false;
                    setBusy(false, "Exit cancelled");
                    done.complete(false);
                    return;
                }
            }

            exiting = true;
            exitCheckInFlight = false;
            setBusy(true, "Shutting down database session...");
            session.shutdown(rollback).whenComplete((ignored, shutdownErr) -> Platform.runLater(() -> {
                if (shutdownErr != null) {
                    exiting = false;
                    setBusy(false, "Shutdown failed");
                    errorNotifier.showError("Exit Failed", "Database failed to close cleanly during shutdown.", shutdownErr);
                    done.completeExceptionally(shutdownErr);
                    return;
                }
                onExitConfirmed.run();
                done.complete(true);
            }));
        }));
        return done;
    }

    /**
     * Prompts the user how to handle an active transaction before close/switch/exit.
     *
     * @return {@code Optional.of(true)} to roll back first, {@code Optional.of(false)} for
     * fail-stop close without rollback, or {@code Optional.empty()} if cancelled
     */
    private Optional<Boolean> confirmActiveTransactionAction(
            CatalogSnapshot.TransactionStatusSnapshot tx,
            String title,
            String rollbackButtonLabel,
            String failStopButtonLabel,
            String actionDescription
    ) {
        Alert alert = new Alert(Alert.AlertType.CONFIRMATION);
        alert.initOwner(ownerStage);
        alert.setTitle(title);

        ButtonType confirmBtn;
        if (tx.failStop()) {
            alert.setHeaderText("Transaction #" + tx.transactionId() + " is in FAIL-STOP state");
            alert.setContentText(
                    "The transaction manager is in fail-stop state and cannot roll back at runtime. "
                            + actionDescription
                            + "\nRecovery will reconcile any uncommitted WAL changes on next open."
            );
            confirmBtn = new ButtonType(failStopButtonLabel, ButtonBar.ButtonData.OK_DONE);
        } else {
            alert.setHeaderText("Active Transaction #" + tx.transactionId());
            alert.setContentText(
                    "An uncommitted transaction is currently active. MiniDB Studio never implicitly commits on close.\n\n"
                            + actionDescription
            );
            confirmBtn = new ButtonType(rollbackButtonLabel, ButtonBar.ButtonData.OK_DONE);
        }

        alert.getButtonTypes().setAll(confirmBtn, ButtonType.CANCEL);
        Optional<ButtonType> result = alert.showAndWait();
        if (result.isPresent() && result.get() == confirmBtn) {
            return Optional.of(!tx.failStop());
        }
        return Optional.empty();
    }

    private void applyCatalogOnFxThread(CatalogSnapshot snapshot) {
        boolean wasOpen = this.currentCatalog.databaseOpen();
        this.currentCatalog = snapshot;
        suppressTabAutoSwitch = true;
        try {
            explorerPane.updateCatalog(snapshot);
        } finally {
            suppressTabAutoSwitch = false;
        }

        boolean open = snapshot.databaseOpen();
        if (!open) {
            toolbarDbChip.setText("No Database");
            toolbarDbChip.setTooltip(new Tooltip("No database connected"));
            pathStatusLabel.setText("Path: —");
            pathStatusLabel.setTooltip(null);
            ownerStage.setTitle("MiniDB Studio");
            sqlWorksheetPane.setExecutionState(false, busy, "Connect to a database to execute SQL");
        } else {
            String dbName = StudioFormat.formatDatabaseName(snapshot.databasePath());
            String fullPath = snapshot.databasePath() != null ? snapshot.databasePath().toString() : "";
            toolbarDbChip.setText(dbName);
            toolbarDbChip.setTooltip(new Tooltip(fullPath));
            pathStatusLabel.setText("Path: " + fullPath);
            pathStatusLabel.setTooltip(new Tooltip(fullPath));
            ownerStage.setTitle("MiniDB Studio — " + dbName);
            if (!wasOpen) {
                workspaceTabs.getSelectionModel().select(schemaTab);
                sqlWorksheetPane.setExecutionState(true, busy, "Ready (" + dbName + ")");
            } else {
                sqlWorksheetPane.setExecutionState(true, busy, null);
            }
        }

        updateBadgesAndControls(snapshot);
    }

    private void updateBadgesAndControls(CatalogSnapshot snapshot) {
        boolean open = snapshot.databaseOpen();
        CatalogSnapshot.TransactionStatusSnapshot tx = snapshot.transaction();

        connectionBadge.getStyleClass().removeAll(
                "status-badge-connected", "status-badge-disconnected", "status-badge-tx-error"
        );
        if (!open) {
            connectionBadge.setText("Disconnected");
            connectionBadge.getStyleClass().add("status-badge-disconnected");
        } else if (snapshot.catalogUnusable() || tx.failStop()) {
            connectionBadge.setText("Connected (Fail-Stop)");
            connectionBadge.getStyleClass().add("status-badge-tx-error");
        } else {
            connectionBadge.setText("Connected");
            connectionBadge.getStyleClass().add("status-badge-connected");
        }

        txBadge.getStyleClass().removeAll(
                "status-badge-disconnected", "status-badge-tx-active", "status-badge-tx-error"
        );
        txBadge.setText(StudioFormat.formatTransactionBadge(tx));
        if (tx.failStop()) {
            txBadge.getStyleClass().add("status-badge-tx-error");
        } else if (tx.active()) {
            txBadge.getStyleClass().add("status-badge-tx-active");
        } else {
            txBadge.getStyleClass().add("status-badge-disconnected");
        }

        updateActionEnablement();
    }

    private void updateActionEnablement() {
        boolean open = currentCatalog.databaseOpen();
        CatalogSnapshot.TransactionStatusSnapshot tx = currentCatalog.transaction();
        boolean canRollback = open && tx.active() && !tx.failStop();

        newMenuItem.setDisable(busy || exiting);
        newButton.setDisable(busy || exiting);
        openMenuItem.setDisable(busy || exiting);
        openButton.setDisable(busy || exiting);
        closeMenuItem.setDisable(busy || exiting || !open);
        closeButton.setDisable(busy || exiting || !open);
        refreshMenuItem.setDisable(busy || exiting || !open);
        refreshButton.setDisable(busy || exiting || !open);
        rollbackMenuItem.setDisable(busy || exiting || !canRollback);
        rollbackButton.setDisable(busy || exiting || !canRollback);
        runStatementMenuItem.setDisable(busy || exiting || !open);
        runScriptMenuItem.setDisable(busy || exiting || !open);
        clearWorksheetMenuItem.setDisable(busy || exiting);
        sqlWorksheetPane.setExecutionState(open, busy || exiting, null);
        exitMenuItem.setDisable(exiting);
    }

    private void setBusy(boolean busy, String statusText) {
        this.busy = busy;
        statusBusyIndicator.setVisible(busy);
        statusBusyIndicator.setManaged(busy);
        if (statusText != null) {
            statusMessageLabel.setText(statusText);
        }
        updateActionEnablement();
    }

    private void showError(String title, String header, Throwable throwable) {
        Alert alert = new Alert(Alert.AlertType.ERROR);
        alert.initOwner(ownerStage);
        alert.setTitle(title);
        alert.setHeaderText(header);
        if (throwable != null) {
            Throwable root = StudioFormat.unwrap(throwable);
            String msg = root.getMessage();
            alert.setContentText((msg != null && !msg.isBlank()) ? msg : root.getClass().getSimpleName());
        }
        alert.showAndWait();
    }

    ExplorerPane getExplorerPane() {
        return explorerPane;
    }

    SchemaInspectorPane getSchemaInspectorPane() {
        return schemaInspectorPane;
    }

    String getConnectionBadgeText() {
        return connectionBadge.getText();
    }

    String getTxBadgeText() {
        return txBadge.getText();
    }

    String getPathStatusText() {
        return pathStatusLabel.getText();
    }

    String getStatusMessageText() {
        return statusMessageLabel.getText();
    }

    String getVersionBadgeText() {
        return versionBadge.getText();
    }

    private void showAboutDialog() {
        Alert alert = new Alert(Alert.AlertType.INFORMATION);
        alert.initOwner(ownerStage);
        alert.setTitle("About MiniDB Studio");
        alert.setHeaderText("MiniDB Studio " + APP_VERSION);
        alert.setContentText(
                "Desktop workbench and SQL REPL for MiniDB\n"
                        + "Java " + System.getProperty("java.version") + " | JavaFX 27.0.1.1\n"
                        + "Database and WAL format compatible with MiniDB 1.x\n"
                        + "MIT License — Copyright (c) 2026 Divyal Goli"
        );
        alert.showAndWait();
    }

    boolean isCloseDisabled() {
        return closeButton.isDisabled();
    }

    boolean isRollbackDisabled() {
        return rollbackButton.isDisabled();
    }

    SqlWorksheetPane getSqlWorksheetPane() {
        return sqlWorksheetPane;
    }

    ResultsPane getResultsPane() {
        return resultsPane;
    }

    ExecutionMessagesPane getExecutionMessagesPane() {
        return executionMessagesPane;
    }

    TabPane getWorkspaceTabs() {
        return workspaceTabs;
    }

    Tab getSchemaTab() {
        return schemaTab;
    }

    Tab getResultsTab() {
        return resultsTab;
    }

    Tab getMessagesTab() {
        return messagesTab;
    }

    QueryHistoryStore getHistoryStore() {
        return historyStore;
    }

    QueryHistoryPane getQueryHistoryPane() {
        return queryHistoryPane;
    }

    Tab getHistoryTab() {
        return historyTab;
    }

    void setActiveTxPrompter(ActiveTxPrompter prompter) {
        this.activeTxPrompter = Objects.requireNonNull(prompter, "prompter must not be null");
    }

    void setErrorNotifier(ErrorNotifier notifier) {
        this.errorNotifier = Objects.requireNonNull(notifier, "notifier must not be null");
    }
}
