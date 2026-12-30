package com.minidb.gui;

import com.minidb.gui.session.DatabaseSession;
import com.minidb.gui.ui.MainWindow;
import javafx.application.Application;
import javafx.scene.Scene;
import javafx.stage.Stage;

import java.net.URL;

/**
 * Primary JavaFX application shell for MiniDB Studio.
 */
public final class StudioApp extends Application {

    private static final String TITLE = "MiniDB Studio";
    private static final double DEFAULT_WIDTH = 1200;
    private static final double DEFAULT_HEIGHT = 760;

    private DatabaseSession session;

    @Override
    public void start(Stage primaryStage) {
        session = new DatabaseSession();
        MainWindow mainWindow = new MainWindow(session, primaryStage);

        Scene scene = new Scene(mainWindow, DEFAULT_WIDTH, DEFAULT_HEIGHT);
        URL stylesheet = StudioApp.class.getResource("/com/minidb/gui/studio.css");
        if (stylesheet != null) {
            scene.getStylesheets().add(stylesheet.toExternalForm());
        }

        primaryStage.setTitle(TITLE);
        primaryStage.setMinWidth(860);
        primaryStage.setMinHeight(580);
        primaryStage.setScene(scene);
        primaryStage.setOnCloseRequest(mainWindow::handleWindowCloseRequest);
        primaryStage.show();
    }

    @Override
    public void stop() throws Exception {
        if (session != null && !session.isShutdown()) {
            session.close();
        }
    }
}
