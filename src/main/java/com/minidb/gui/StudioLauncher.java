package com.minidb.gui;

import javafx.application.Application;

/**
 * Non-{@link Application} entry point for MiniDB Studio so JavaFX initializes cleanly on Java 27.
 */
public final class StudioLauncher {

    private StudioLauncher() {
    }

    public static void main(String[] args) {
        Application.launch(StudioApp.class, args);
    }
}
