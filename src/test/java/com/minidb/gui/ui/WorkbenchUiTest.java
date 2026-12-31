package com.minidb.gui.ui;

import com.minidb.execution.Database;
import com.minidb.execution.QueryResult;
import com.minidb.gui.session.CatalogSnapshot;
import com.minidb.gui.session.DatabaseSession;
import com.minidb.gui.session.QueryHistoryStore;
import com.minidb.gui.session.ScriptExecutionReport;
import javafx.application.Platform;
import javafx.geometry.Pos;
import javafx.scene.Scene;
import javafx.scene.control.Tab;
import javafx.scene.control.TableCell;
import javafx.scene.control.TableColumn;
import javafx.scene.control.TableView;
import javafx.scene.control.TreeItem;
import javafx.scene.layout.BorderPane;
import javafx.stage.Stage;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkbenchUiTest {

    private static final AtomicBoolean FX_AVAILABLE = new AtomicBoolean(false);

    @TempDir
    Path tempDir;

    @BeforeAll
    static void startJavaFxToolkit() throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        try {
            Platform.startup(() -> {
                Platform.setImplicitExit(false);
                FX_AVAILABLE.set(true);
                latch.countDown();
            });
            assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (IllegalStateException alreadyStarted) {
            FX_AVAILABLE.set(true);
        } catch (Throwable unavailable) {
            FX_AVAILABLE.set(false);
        }
    }

    @Test
    void explorerAndInspectorReflectDatabaseTablesIndexesAndDdlRefresh() throws Exception {
        Assumptions.assumeTrue(FX_AVAILABLE.get(), "JavaFX graphics toolkit unavailable");

        Path dbPath = tempDir.resolve("workbench_demo.db");
        try (Database seed = Database.open(dbPath)) {
            seed.execute("CREATE TABLE orders (id INT NOT NULL, total DOUBLE NULL, note VARCHAR(40) NULL);");
            seed.execute("CREATE TABLE accounts (id INT NOT NULL, owner VARCHAR(30) NOT NULL);");
            seed.execute("CREATE INDEX idx_accounts_id ON accounts (id);");
        }

        try (DatabaseSession session = new DatabaseSession()) {
            Stage stage = onFxThread(Stage::new);
            MainWindow window = onFxThread(() -> new MainWindow(session, stage));

            onFxThread(() -> {
                assertEquals("Disconnected", window.getConnectionBadgeText());
                assertEquals("TX: None", window.getTxBadgeText());
                assertEquals("v1.2.1", window.getVersionBadgeText());
                assertEquals("MiniDB Studio", stage.getTitle());
                assertTrue(window.isCloseDisabled());
                assertTrue(window.getSqlWorksheetPane().isRunDisabled());
                assertTrue(window.getSqlWorksheetPane().isRunScriptDisabled());
                assertNull(window.getExplorerPane().getTreeView().getRoot());
                return null;
            });

            CatalogSnapshot.OpenResult opened = session.open(dbPath).get(10, TimeUnit.SECONDS);
            window.applyCatalogSnapshot(opened.catalog());
            flushFxQueue();

            onFxThread(() -> {
                assertEquals("Connected", window.getConnectionBadgeText());
                assertEquals("Path: " + dbPath.toAbsolutePath().normalize(), window.getPathStatusText());
                assertFalse(window.isCloseDisabled());
                assertTrue(window.isRollbackDisabled());
                assertFalse(window.getSqlWorksheetPane().isRunDisabled());
                assertFalse(window.getSqlWorksheetPane().isRunScriptDisabled());

                TreeItem<ExplorerPane.ExplorerNode> root = window.getExplorerPane().getTreeView().getRoot();
                assertNotNull(root);
                assertEquals(2, root.getChildren().size());
                assertEquals("2 tables", window.getExplorerPane().getCountText());

                // Tables are sorted case-insensitively: accounts first, orders second; first table auto-selected.
                assertEquals("accounts", window.getSchemaInspectorPane().getInspectedTableTitle());
                assertEquals(2, window.getSchemaInspectorPane().getColumnsTable().getItems().size());
                assertEquals("VARCHAR(30)", window.getSchemaInspectorPane().getColumnsTable().getItems().get(1).dataType());
                assertEquals("NOT NULL", window.getSchemaInspectorPane().getColumnsTable().getItems().get(1).nullability());
                assertEquals(1, window.getSchemaInspectorPane().getIndexesTable().getItems().size());
                assertEquals("idx_accounts_id", window.getSchemaInspectorPane().getIndexesTable().getItems().getFirst().name());

                // Selecting the second table updates the Schema Inspector columns & indexes.
                window.getExplorerPane().getTreeView().getSelectionModel().select(root.getChildren().get(1));
                assertEquals("orders", window.getSchemaInspectorPane().getInspectedTableTitle());
                assertEquals(3, window.getSchemaInspectorPane().getColumnsTable().getItems().size());
                assertEquals("DOUBLE", window.getSchemaInspectorPane().getColumnsTable().getItems().get(1).dataType());
                assertEquals("NULL", window.getSchemaInspectorPane().getColumnsTable().getItems().get(1).nullability());
                assertEquals(0, window.getSchemaInspectorPane().getIndexesTable().getItems().size());
                return null;
            });

            // DDL executes through DatabaseSession; refresh updates Explorer & Inspector while keeping selection.
            session.execute("CREATE INDEX idx_orders_id ON orders (id);").get(10, TimeUnit.SECONDS);
            session.execute("CREATE TABLE products (sku VARCHAR(16) NOT NULL);").get(10, TimeUnit.SECONDS);
            window.applyCatalogSnapshot(session.refreshMetadata().get(10, TimeUnit.SECONDS));
            flushFxQueue();

            onFxThread(() -> {
                assertEquals("3 tables", window.getExplorerPane().getCountText());
                assertEquals("orders", window.getSchemaInspectorPane().getInspectedTableTitle());
                assertEquals(1, window.getSchemaInspectorPane().getIndexesTable().getItems().size());
                assertEquals("idx_orders_id", window.getSchemaInspectorPane().getIndexesTable().getItems().getFirst().name());
                return null;
            });

            // Explicit transaction activates badge + Rollback button, then closes safely after rollback.
            session.execute("BEGIN;").get(10, TimeUnit.SECONDS);
            window.applyCatalogSnapshot(session.refreshMetadata().get(10, TimeUnit.SECONDS));
            flushFxQueue();

            onFxThread(() -> {
                assertTrue(window.getTxBadgeText().contains("ACTIVE"));
                assertFalse(window.isRollbackDisabled());
                return null;
            });

            window.applyCatalogSnapshot(session.rollbackTransaction().get(10, TimeUnit.SECONDS));
            session.closeDatabase(false).get(10, TimeUnit.SECONDS);
            window.applyCatalogSnapshot(CatalogSnapshot.closed());
            flushFxQueue();

            onFxThread(() -> {
                assertEquals("Disconnected", window.getConnectionBadgeText());
                assertEquals("TX: None", window.getTxBadgeText());
                assertTrue(window.isCloseDisabled());
                assertNull(window.getExplorerPane().getTreeView().getRoot());
                return null;
            });
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void worksheetExecutionCoversSingleSelectedScriptNullsAlignmentDdlDmlErrorsAndTransactions() throws Exception {
        Assumptions.assumeTrue(FX_AVAILABLE.get(), "JavaFX graphics toolkit unavailable");

        Path dbPath = tempDir.resolve("worksheet_e2e.db");
        try (DatabaseSession session = new DatabaseSession()) {
            Stage stage = onFxThread(() -> {
                Stage s = new Stage();
                s.setScene(new Scene(new javafx.scene.layout.Pane(), 1000, 700));
                return s;
            });
            MainWindow window = onFxThread(() -> {
                MainWindow mw = new MainWindow(session, stage);
                stage.getScene().setRoot(mw);
                return mw;
            });

            CatalogSnapshot.OpenResult opened = session.open(dbPath).get(10, TimeUnit.SECONDS);
            window.applyCatalogSnapshot(opened.catalog());
            flushFxQueue();

            // 1. Run Script with DDL + DML + multiple SELECTs (including NULLs and numeric columns)
            String setupScript = """
                    CREATE TABLE items (id INT NOT NULL, amount BIGINT NULL, name VARCHAR(32) NULL, active BOOLEAN NOT NULL);
                    INSERT INTO items VALUES (1, 100, 'Alpha', true), (2, NULL, 'NULL', false);
                    UPDATE items SET amount = 250 WHERE id = 1;
                    SELECT id, amount, name, active FROM items;
                    SELECT id, name FROM items WHERE id > 999;
                    """;
            onFxThread(() -> {
                window.getSqlWorksheetPane().setSqlText(setupScript);
                return null;
            });
            ScriptExecutionReport scriptReport = onFxThread(() -> window.executeSqlAsync(
                    window.getSqlWorksheetPane().getSqlText(), true
            )).get(10, TimeUnit.SECONDS);
            flushFxQueue();

            assertTrue(scriptReport.isSuccess());
            assertEquals(5, scriptReport.outcomes().size());

            onFxThread(() -> {
                // Explorer refreshed automatically after DDL in script
                assertEquals("1 table", window.getExplorerPane().getCountText());

                // Results tab is selected and shows 2 query tabs + 1 DML/DDL outcomes tab
                assertEquals(window.getResultsTab(), window.getWorkspaceTabs().getSelectionModel().getSelectedItem());
                List<Tab> tabs = window.getResultsPane().getResultTabs().getTabs();
                assertEquals(3, tabs.size());
                assertEquals("Result 1 (2 rows)", tabs.get(0).getText());
                assertEquals("Result 2 (0 rows)", tabs.get(1).getText());
                assertTrue(tabs.get(2).getText().contains("3 row(s) affected"));

                // Verify actual columns, SQL NULL vs literal "NULL", and numeric cell right-alignment
                BorderPane gridPane = (BorderPane) tabs.get(0).getContent();
                TableView<List<String>> tv = (TableView<List<String>>) gridPane.getCenter();
                assertEquals(4, tv.getColumns().size());
                assertEquals(2, tv.getItems().size());
                assertNull(tv.getItems().get(1).get(1)); // SQL NULL preserved
                assertEquals("NULL", tv.getItems().get(1).get(2)); // Literal string 'NULL' preserved

                TableColumn<List<String>, String> idCol = (TableColumn<List<String>, String>) tv.getColumns().get(0);
                TableColumn<List<String>, String> nameCol = (TableColumn<List<String>, String>) tv.getColumns().get(2);
                TableCell<List<String>, String> idCell = idCol.getCellFactory().call(idCol);
                TableCell<List<String>, String> nameCell = nameCol.getCellFactory().call(nameCol);
                assertEquals(Pos.CENTER_RIGHT, idCell.getAlignment());
                assertEquals(Pos.CENTER_LEFT, nameCell.getAlignment());

                // Verify empty query result keeps its column metadata
                BorderPane emptyGridPane = (BorderPane) tabs.get(1).getContent();
                TableView<List<String>> emptyTv = (TableView<List<String>>) emptyGridPane.getCenter();
                assertEquals(2, emptyTv.getColumns().size());
                assertEquals(0, emptyTv.getItems().size());

                // Execution Messages contain DDL, DML, QUERY, INFO summary
                var entries = window.getExecutionMessagesPane().getEntries();
                assertTrue(entries.stream().anyMatch(e -> e.level() == ExecutionMessagesPane.Level.DDL));
                assertTrue(entries.stream().anyMatch(e -> e.level() == ExecutionMessagesPane.Level.DML
                        && e.message().contains("2 row(s) affected")));
                assertTrue(entries.stream().anyMatch(e -> e.level() == ExecutionMessagesPane.Level.QUERY
                        && e.message().contains("0 rows (2 columns)")));
                assertEquals(1, window.getHistoryStore().size());
                return null;
            });

            // 2. Selected SQL execution runs ONLY the selected single statement (not the surrounding SQL)
            String multiEditorSql = "DELETE FROM items WHERE id = 2;\nSELECT id FROM items;";
            String selectedStmt = "DELETE FROM items WHERE id = 2;";
            int selStart = 0;
            int selEnd = selectedStmt.length();

            String resolved = onFxThread(() -> {
                window.getSqlWorksheetPane().setSqlText(multiEditorSql);
                window.getSqlWorksheetPane().selectSqlRange(selStart, selEnd);
                return window.getSqlWorksheetPane().resolveSingleStatementSql();
            });
            assertEquals(selectedStmt, resolved);

            ScriptExecutionReport deleteReport = onFxThread(() -> window.executeSqlAsync(resolved, false))
                    .get(10, TimeUnit.SECONDS);
            flushFxQueue();
            assertTrue(deleteReport.isSuccess());
            assertEquals(1, deleteReport.outcomes().size());
            onFxThread(() -> {
                assertTrue(window.getResultsPane().getSummaryText().contains("1 row(s) affected"));
                return null;
            });

            // 3. Partial script failure preserves earlier Result Set and logs CLI-consistent error
            String failingScript = """
                    SELECT id, amount FROM items;
                    SELECT * FROM does_not_exist;
                    """;
            ScriptExecutionReport partialReport = onFxThread(() -> window.executeSqlAsync(failingScript, true))
                    .get(10, TimeUnit.SECONDS);
            flushFxQueue();

            assertFalse(partialReport.isSuccess());
            assertEquals(1, partialReport.outcomes().size());
            onFxThread(() -> {
                assertTrue(window.getResultsPane().isPartialFailureBannerVisible());
                assertTrue(window.getResultsPane().getPartialFailureBannerText().contains("Semantic Error"));
                assertEquals(1, window.getResultsPane().getResultTabs().getTabs().size());
                assertEquals("Result 1 (1 row)", window.getResultsPane().getResultTabs().getTabs().getFirst().getText());
                assertTrue(window.getExecutionMessagesPane().getEntries().stream().anyMatch(
                        e -> e.level() == ExecutionMessagesPane.Level.ERROR
                                && e.message().contains("Semantic Error:")
                                && e.detail() != null
                                && e.detail().contains("Preserved 1 earlier completed statement outcome")
                ));
                return null;
            });

            // 4. Syntax error in single statement routes directly to Messages with "Syntax Error:"
            ScriptExecutionReport syntaxReport = onFxThread(() -> window.executeSqlAsync("SELECT FROM;", false))
                    .get(10, TimeUnit.SECONDS);
            flushFxQueue();
            assertFalse(syntaxReport.isSuccess());
            onFxThread(() -> {
                assertEquals(window.getMessagesTab(), window.getWorkspaceTabs().getSelectionModel().getSelectedItem());
                assertTrue(window.getExecutionMessagesPane().getEntries().stream().anyMatch(
                        e -> e.level() == ExecutionMessagesPane.Level.ERROR
                                && e.message().contains("Syntax Error:")
                ));
                return null;
            });

            // 5. Transaction status updates across BEGIN; and COMMIT;
            onFxThread(() -> window.executeSqlAsync("BEGIN;", false)).get(10, TimeUnit.SECONDS);
            flushFxQueue();
            onFxThread(() -> {
                assertTrue(window.getTxBadgeText().contains("ACTIVE"));
                assertTrue(window.getExecutionMessagesPane().getEntries().stream().anyMatch(
                        e -> e.level() == ExecutionMessagesPane.Level.TX
                                && e.message().contains("ACTIVE")
                ));
                return null;
            });

            onFxThread(() -> window.executeSqlAsync("COMMIT;", false)).get(10, TimeUnit.SECONDS);
            flushFxQueue();
            onFxThread(() -> {
                assertEquals("TX: None", window.getTxBadgeText());
                assertTrue(window.getExecutionMessagesPane().getEntries().stream().anyMatch(
                        e -> e.level() == ExecutionMessagesPane.Level.TX
                                && e.message().contains("TX: None")
                ));
                return null;
            });
        }
    }

    @Test
    void queryHistoryLoadWithoutExecutionClearConfirmationAndSafeSwitchingClosing() throws Exception {
        Assumptions.assumeTrue(FX_AVAILABLE.get(), "JavaFX graphics toolkit unavailable");

        Path db1 = tempDir.resolve("first.db");
        Path db2 = tempDir.resolve("second.db");
        try (Database s1 = Database.open(db1)) {
            s1.execute("CREATE TABLE alpha (id INT NOT NULL);");
        }
        try (Database s2 = Database.open(db2)) {
            s2.execute("CREATE TABLE beta (k INT NOT NULL, label VARCHAR(20));");
            s2.execute("INSERT INTO beta VALUES (1, 'hello');");
        }

        try (DatabaseSession session = new DatabaseSession()) {
            Stage stage = onFxThread(() -> {
                Stage s = new Stage();
                s.setScene(new Scene(new javafx.scene.layout.Pane(), 1000, 700));
                return s;
            });
            MainWindow window = onFxThread(() -> {
                MainWindow mw = new MainWindow(session, stage);
                stage.getScene().setRoot(mw);
                return mw;
            });

            // 1. Open db1 through MainWindow.openOrSwitchDatabaseAsync
            CatalogSnapshot.OpenResult opened1 = onFxThread(() -> window.openOrSwitchDatabaseAsync(db1))
                    .get(10, TimeUnit.SECONDS);
            assertNotNull(opened1);
            flushFxQueue();
            onFxThread(() -> {
                assertEquals("Connected", window.getConnectionBadgeText());
                assertEquals("1 table", window.getExplorerPane().getCountText());
                assertTrue(window.getQueryHistoryPane().isClearDisabled());
                return null;
            });

            // 2. Execute commands in order -> QueryHistoryPane refreshes automatically
            onFxThread(() -> window.executeSqlAsync("INSERT INTO alpha VALUES (10);", false)).get(10, TimeUnit.SECONDS);
            onFxThread(() -> window.executeSqlAsync("SELECT id FROM alpha;", false)).get(10, TimeUnit.SECONDS);
            onFxThread(() -> window.executeSqlAsync("SELECT bad FROM missing;", false)).get(10, TimeUnit.SECONDS);
            flushFxQueue();

            onFxThread(() -> {
                assertEquals(3, window.getHistoryStore().size());
                assertEquals("3 / 500", window.getQueryHistoryPane().getCountText());
                assertFalse(window.getQueryHistoryPane().isClearDisabled());
                List<QueryHistoryStore.HistoryEntry> list = window.getQueryHistoryPane().getListView().getItems();
                assertEquals(1, list.get(0).number());
                assertTrue(list.get(0).success());
                assertEquals(2, list.get(1).number());
                assertTrue(list.get(1).success());
                assertEquals(3, list.get(2).number());
                assertFalse(list.get(2).success());

                // Navigate tabs cleanly (Results <-> Execution Messages <-> Query History)
                window.getWorkspaceTabs().getSelectionModel().select(window.getResultsTab());
                assertEquals(window.getResultsTab(), window.getWorkspaceTabs().getSelectionModel().getSelectedItem());
                window.getWorkspaceTabs().getSelectionModel().select(window.getMessagesTab());
                assertEquals(window.getMessagesTab(), window.getWorkspaceTabs().getSelectionModel().getSelectedItem());
                window.getWorkspaceTabs().getSelectionModel().select(window.getHistoryTab());
                assertEquals(window.getHistoryTab(), window.getWorkspaceTabs().getSelectionModel().getSelectedItem());

                // 3. Selecting history entry loads SQL into Worksheet WITHOUT executing it
                int messageCountBeforeSelect = window.getExecutionMessagesPane().getEntries().size();
                window.getSqlWorksheetPane().setSqlText("-- something else");
                window.getQueryHistoryPane().getListView().getSelectionModel().select(0);

                assertEquals("INSERT INTO alpha VALUES (10);", window.getSqlWorksheetPane().getSqlText());
                assertEquals(3, window.getHistoryStore().size());
                assertEquals(messageCountBeforeSelect, window.getExecutionMessagesPane().getEntries().size());
                assertTrue(window.getSqlWorksheetPane().getStatusText().contains("not executed"));

                // 4. Clear History confirmation: Cancel preserves history; Confirm clears it
                AtomicBoolean confirmDecision = new AtomicBoolean(false);
                window.getQueryHistoryPane().setClearConfirmation(confirmDecision::get);
                window.getQueryHistoryPane().requestClearHistory();
                assertEquals(3, window.getHistoryStore().size());

                confirmDecision.set(true);
                window.getQueryHistoryPane().requestClearHistory();
                assertEquals(0, window.getHistoryStore().size());
                assertEquals("0 / 500", window.getQueryHistoryPane().getCountText());
                assertTrue(window.getQueryHistoryPane().isClearDisabled());
                return null;
            });

            // 5. Active transaction: Cancel keeps db1 open & TX active; Rollback & Switch discards uncommitted work
            onFxThread(() -> window.executeSqlAsync("BEGIN;", false)).get(10, TimeUnit.SECONDS);
            onFxThread(() -> window.executeSqlAsync("INSERT INTO alpha VALUES (999);", false)).get(10, TimeUnit.SECONDS);
            flushFxQueue();

            AtomicInteger promptCalls = new AtomicInteger();
            AtomicBoolean promptAcceptRollback = new AtomicBoolean(false);
            onFxThread(() -> {
                window.setActiveTxPrompter((tx, title, rbLabel, fsLabel, desc) -> {
                    promptCalls.incrementAndGet();
                    return promptAcceptRollback.get() ? Optional.of(true) : Optional.empty();
                });
                return null;
            });

            // Switch cancelled -> stays connected to db1 with active TX
            CatalogSnapshot.OpenResult cancelledSwitch =
                    onFxThread(() -> window.openOrSwitchDatabaseAsync(db2)).get(10, TimeUnit.SECONDS);
            assertNull(cancelledSwitch);
            assertEquals(1, promptCalls.get());
            flushFxQueue();
            onFxThread(() -> {
                assertEquals("Connected", window.getConnectionBadgeText());
                assertTrue(window.getPathStatusText().endsWith("first.db"));
                assertTrue(window.getTxBadgeText().contains("ACTIVE"));
                return null;
            });

            // Close cancelled -> stays connected to db1 with active TX
            boolean closedAfterCancel =
                    onFxThread(window::closeDatabaseWithPromptAsync).get(10, TimeUnit.SECONDS);
            assertFalse(closedAfterCancel);
            assertEquals(2, promptCalls.get());

            // Rollback & Switch -> rolls back 999 without commit, closes db1, clears stale results, opens db2
            promptAcceptRollback.set(true);
            CatalogSnapshot.OpenResult switchedToDb2 =
                    onFxThread(() -> window.openOrSwitchDatabaseAsync(db2)).get(10, TimeUnit.SECONDS);
            assertNotNull(switchedToDb2);
            flushFxQueue();
            onFxThread(() -> {
                assertTrue(window.getPathStatusText().endsWith("second.db"));
                assertEquals("beta", window.getSchemaInspectorPane().getInspectedTableTitle());
                assertEquals("TX: None", window.getTxBadgeText());
                assertTrue(window.getResultsPane().getResultTabs().getTabs().isEmpty());
                assertEquals(window.getSchemaTab(), window.getWorkspaceTabs().getSelectionModel().getSelectedItem());
                return null;
            });

            // Active TX on db2 -> Rollback & Close cleans up & unlocks db2 cleanly
            onFxThread(() -> window.executeSqlAsync("BEGIN;", false)).get(10, TimeUnit.SECONDS);
            onFxThread(() -> window.executeSqlAsync("INSERT INTO beta VALUES (2, 'uncommitted');", false))
                    .get(10, TimeUnit.SECONDS);
            flushFxQueue();

            boolean closedAfterRollback =
                    onFxThread(window::closeDatabaseWithPromptAsync).get(10, TimeUnit.SECONDS);
            assertTrue(closedAfterRollback);
            flushFxQueue();
            onFxThread(() -> {
                assertEquals("Disconnected", window.getConnectionBadgeText());
                assertEquals("TX: None", window.getTxBadgeText());
                assertTrue(window.isCloseDisabled());
                assertNull(window.getExplorerPane().getTreeView().getRoot());
                return null;
            });
        }

        // Verify outside session that both db1 and db2 file locks were released & neither committed uncommitted rows
        try (Database check1 = Database.open(db1)) {
            QueryResult q1 = (QueryResult) check1.execute("SELECT id FROM alpha;");
            assertEquals(1, q1.rows().size());
            assertEquals("10", q1.rows().getFirst().getValue(0).toString());
        }
        try (Database check2 = Database.open(db2)) {
            QueryResult q2 = (QueryResult) check2.execute("SELECT k FROM beta;");
            assertEquals(1, q2.rows().size());
            assertEquals("1", q2.rows().getFirst().getValue(0).toString());
        }
    }

    @Test
    void failedSwitchClearsStaleResultsAndRepeatedExitRequestsDoNotDuplicatePrompts() throws Exception {
        Assumptions.assumeTrue(FX_AVAILABLE.get(), "JavaFX graphics toolkit unavailable");

        Path db1 = tempDir.resolve("switch_source.db");
        Path lockedTarget = tempDir.resolve("locked_target.db");
        try (Database s1 = Database.open(db1)) {
            s1.execute("CREATE TABLE items (id INT NOT NULL);");
            s1.execute("INSERT INTO items VALUES (7);");
        }

        try (Database externalLockHolder = Database.open(lockedTarget);
             DatabaseSession session = new DatabaseSession()) {
            Stage stage = onFxThread(() -> {
                Stage s = new Stage();
                s.setScene(new Scene(new javafx.scene.layout.Pane(), 1000, 700));
                return s;
            });
            MainWindow window = onFxThread(() -> {
                MainWindow mw = new MainWindow(session, stage);
                stage.getScene().setRoot(mw);
                return mw;
            });

            AtomicInteger errorNotifications = new AtomicInteger();
            onFxThread(() -> {
                window.setErrorNotifier((title, header, ex) -> errorNotifications.incrementAndGet());
                return null;
            });

            // Open db1 and populate ResultsPane with a query result
            onFxThread(() -> window.openOrSwitchDatabaseAsync(db1)).get(10, TimeUnit.SECONDS);
            onFxThread(() -> window.executeSqlAsync("SELECT id FROM items;", false)).get(10, TimeUnit.SECONDS);
            flushFxQueue();

            onFxThread(() -> {
                assertEquals(1, window.getResultsPane().getResultTabs().getTabs().size());
                assertEquals(window.getResultsTab(), window.getWorkspaceTabs().getSelectionModel().getSelectedItem());
                return null;
            });

            // Attempt switch to lockedTarget: db1 closes cleanly first, then opening lockedTarget fails
            CompletionException switchEx = assertThrows(
                    CompletionException.class,
                    () -> onFxThread(() -> window.openOrSwitchDatabaseAsync(lockedTarget)).join()
            );
            assertNotNull(switchEx.getCause());
            flushFxQueue();

            onFxThread(() -> {
                assertEquals(1, errorNotifications.get());
                assertEquals("Disconnected", window.getConnectionBadgeText());
                assertTrue(window.getResultsPane().getResultTabs().getTabs().isEmpty());
                assertEquals(window.getSchemaTab(), window.getWorkspaceTabs().getSelectionModel().getSelectedItem());
                return null;
            });

            // Reopen db1 and start an explicit transaction to test duplicate exit prompt suppression
            onFxThread(() -> window.openOrSwitchDatabaseAsync(db1)).get(10, TimeUnit.SECONDS);
            onFxThread(() -> window.executeSqlAsync("BEGIN;", false)).get(10, TimeUnit.SECONDS);
            flushFxQueue();

            AtomicInteger exitPrompts = new AtomicInteger();
            AtomicBoolean approveExit = new AtomicBoolean(false);
            AtomicInteger onExitCallbackCount = new AtomicInteger();
            onFxThread(() -> {
                window.setActiveTxPrompter((tx, title, rbLabel, fsLabel, desc) -> {
                    exitPrompts.incrementAndGet();
                    return approveExit.get() ? Optional.of(true) : Optional.empty();
                });
                return null;
            });

            // Two rapid back-to-back exit requests on FX thread must queue only ONE prompt
            CompletableFuture<Boolean> firstExit = new CompletableFuture<>();
            CompletableFuture<Boolean> secondExit = new CompletableFuture<>();
            onFxThread(() -> {
                window.requestApplicationExitAsync(onExitCallbackCount::incrementAndGet)
                        .whenComplete((r, e) -> {
                            if (e != null) firstExit.completeExceptionally(e);
                            else firstExit.complete(r);
                        });
                window.requestApplicationExitAsync(onExitCallbackCount::incrementAndGet)
                        .whenComplete((r, e) -> {
                            if (e != null) secondExit.completeExceptionally(e);
                            else secondExit.complete(r);
                        });
                return null;
            });

            assertFalse(firstExit.get(10, TimeUnit.SECONDS));
            assertFalse(secondExit.get(10, TimeUnit.SECONDS));
            assertEquals(1, exitPrompts.get());
            assertEquals(0, onExitCallbackCount.get());

            // Subsequent exit request after cancel succeeds once approved
            approveExit.set(true);
            boolean exited = onFxThread(() -> window.requestApplicationExitAsync(onExitCallbackCount::incrementAndGet))
                    .get(10, TimeUnit.SECONDS);
            assertTrue(exited);
            assertEquals(2, exitPrompts.get());
            assertEquals(1, onExitCallbackCount.get());
            assertTrue(session.isShutdown());
        }
    }

    @Test
    void newDatabaseInitializesExplorerProtectsExistingFilesAndPreservesSwitching() throws Exception {
        Assumptions.assumeTrue(FX_AVAILABLE.get(), "JavaFX graphics toolkit unavailable");

        Path existingDb = tempDir.resolve("preexisting.db");
        try (Database seed = Database.open(existingDb)) {
            seed.execute("CREATE TABLE legacy (id INT NOT NULL);");
        }
        Path brandNewDb = tempDir.resolve("studio_created.db");
        Path invalidParentDb = tempDir.resolve("missing_folder").resolve("bad.db");

        try (DatabaseSession session = new DatabaseSession()) {
            Stage stage = onFxThread(() -> {
                Stage s = new Stage();
                s.setScene(new Scene(new javafx.scene.layout.Pane(), 1000, 700));
                return s;
            });
            MainWindow window = onFxThread(() -> {
                MainWindow mw = new MainWindow(session, stage);
                stage.getScene().setRoot(mw);
                return mw;
            });

            AtomicInteger errors = new AtomicInteger();
            onFxThread(() -> {
                window.setErrorNotifier((title, header, ex) -> errors.incrementAndGet());
                return null;
            });

            // 1. Creating a brand-new database updates Explorer, connection badge, path, and SQL capability.
            CatalogSnapshot.OpenResult created =
                    onFxThread(() -> window.createDatabaseAsync(brandNewDb)).get(10, TimeUnit.SECONDS);
            assertNotNull(created);
            flushFxQueue();

            onFxThread(() -> {
                assertEquals("Connected", window.getConnectionBadgeText());
                assertEquals("Path: " + brandNewDb.toAbsolutePath().normalize(), window.getPathStatusText());
                assertEquals("0 tables", window.getExplorerPane().getCountText());
                assertNotNull(window.getExplorerPane().getTreeView().getRoot());
                assertFalse(window.isCloseDisabled());
                assertFalse(window.getSqlWorksheetPane().isRunDisabled());
                return null;
            });

            // Execute DDL inside newly created DB and confirm Explorer refreshes.
            onFxThread(() -> window.executeSqlAsync("CREATE TABLE notes (id INT NOT NULL, body VARCHAR(40));", false))
                    .get(10, TimeUnit.SECONDS);
            flushFxQueue();
            onFxThread(() -> {
                assertEquals("1 table", window.getExplorerPane().getCountText());
                assertEquals("notes", window.getSchemaInspectorPane().getInspectedTableTitle());
                return null;
            });

            // 2. Attempting to create over an existing .db file fails safely without replacing current session.
            CompletionException existsErr = assertThrows(
                    CompletionException.class,
                    () -> onFxThread(() -> window.createDatabaseAsync(existingDb)).join()
            );
            assertInstanceOf(FileAlreadyExistsException.class, existsErr.getCause());
            flushFxQueue();

            // 3. Invalid parent path fails safely while keeping current connection intact.
            CompletionException invalidPathErr = assertThrows(
                    CompletionException.class,
                    () -> onFxThread(() -> window.createDatabaseAsync(invalidParentDb)).join()
            );
            assertNotNull(invalidPathErr.getCause());
            flushFxQueue();

            onFxThread(() -> {
                assertEquals(2, errors.get());
                assertEquals("Connected", window.getConnectionBadgeText());
                assertTrue(window.getPathStatusText().endsWith("studio_created.db"));
                assertEquals("1 table", window.getExplorerPane().getCountText());
                return null;
            });

            // 4. Existing open/switch workflow still opens preexisting.db cleanly.
            CatalogSnapshot.OpenResult switched =
                    onFxThread(() -> window.openOrSwitchDatabaseAsync(existingDb)).get(10, TimeUnit.SECONDS);
            assertNotNull(switched);
            flushFxQueue();

            onFxThread(() -> {
                assertTrue(window.getPathStatusText().endsWith("preexisting.db"));
                assertEquals("legacy", window.getSchemaInspectorPane().getInspectedTableTitle());
                assertEquals("1 table", window.getExplorerPane().getCountText());
                return null;
            });

            assertTrue(Files.exists(brandNewDb));
        }
    }

    private static <T> T onFxThread(Callable<T> action) throws Exception {
        CompletableFuture<T> future = new CompletableFuture<>();
        Platform.runLater(() -> {
            try {
                future.complete(action.call());
            } catch (Throwable ex) {
                future.completeExceptionally(ex);
            }
        });
        return future.get(10, TimeUnit.SECONDS);
    }

    private static void flushFxQueue() throws Exception {
        onFxThread(() -> null);
    }
}
