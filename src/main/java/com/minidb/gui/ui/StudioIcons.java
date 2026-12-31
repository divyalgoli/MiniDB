package com.minidb.gui.ui;

import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.layout.StackPane;
import javafx.scene.paint.Color;
import javafx.scene.shape.SVGPath;

/**
 * Lightweight vector icons rendered via JavaFX {@link SVGPath} without external icon dependencies.
 */
final class StudioIcons {

    private StudioIcons() {
    }

    static Node databaseIcon() {
        return icon(
                "M12 3C7.58 3 4 4.34 4 6v12c0 1.66 3.58 3 8 3s8-1.34 8-3V6c0-1.66-3.58-3-8-3zm0 2c3.31 0 6 .9 6 1.5S15.31 8 12 8 6 7.1 6 6.5 8.69 5 12 5zm0 14c-3.31 0-6-.9-6-1.5v-2.23c1.56.78 3.69 1.23 6 1.23s4.44-.45 6-1.23v2.23c0 .6-2.69 1.5-6 1.5zm0-4.5c-3.31 0-6-.9-6-1.5V9.77c1.56.78 3.69 1.23 6 1.23s4.44-.45 6-1.23V13c0 .6-2.69 1.5-6 1.5z",
                "#1d4e78",
                14
        );
    }

    static Node tableIcon() {
        return icon(
                "M3 4h18v16H3V4zm2 4v3h6V8H5zm8 0v3h6V8h-6zm-8 5v5h6v-5H5zm8 0v5h6v-5h-6z",
                "#2563eb",
                13
        );
    }

    static Node folderIcon() {
        return icon(
                "M10 4H4c-1.1 0-2 .9-2 2v12c0 1.1.9 2 2 2h16c1.1 0 2-.9 2-2V8c0-1.1-.9-2-2-2h-8l-2-2z",
                "#64748b",
                13
        );
    }

    static Node columnIcon(boolean nullable) {
        return icon(
                "M4 5h16v3H4V5zm0 5h10v3H4v-3zm0 5h16v3H4v-3z",
                nullable ? "#64748b" : "#0f766e",
                12
        );
    }

    static Node indexIcon(boolean usable) {
        return icon(
                "M13 2L4 14h6l-1 8 9-12h-6l1-8z",
                usable ? "#b45309" : "#b91c1c",
                13
        );
    }

    static Node warningIcon() {
        return icon(
                "M1 21h22L12 2 1 21zm12-3h-2v-2h2v2zm0-4h-2v-4h2v4z",
                "#b45309",
                13
        );
    }

    static Node newDatabaseIcon() {
        return icon(
                "M14 2H6c-1.1 0-2 .9-2 2v16c0 1.1.9 2 2 2h12c1.1 0 2-.9 2-2V8l-6-6zm2 14h-3v3h-2v-3H8v-2h3v-3h2v3h3v2zm-3-7V3.5L18.5 9H13z",
                "#1d4e78",
                13
        );
    }

    static Node openIcon() {
        return icon(
                "M20 6h-8l-2-2H4c-1.1 0-2 .9-2 2v12c0 1.1.9 2 2 2h16c1.1 0 2-.9 2-2V8c0-1.1-.9-2-2-2zm0 12H4V8h16v10z",
                "#ffffff",
                13
        );
    }

    static Node closeIcon() {
        return icon(
                "M18.3 5.71L12 12l6.3 6.29-1.41 1.42L10.59 13.4 4.29 19.71 2.88 18.3 9.17 12 2.88 5.71 4.29 4.29 10.59 10.6l6.3-6.31z",
                "#475569",
                12
        );
    }

    static Node refreshIcon() {
        return icon(
                "M17.65 6.35A7.958 7.958 0 0012 4c-4.42 0-7.99 3.58-7.99 8s3.57 8 7.99 8c3.73 0 6.84-2.55 7.73-6h-2.08A5.99 5.99 0 0112 18c-3.31 0-6-2.69-6-6s2.69-6 6-6c1.66 0 3.14.69 4.22 1.78L13 11h7V4l-2.35 2.35z",
                "#334155",
                13
        );
    }

    static Node rollbackIcon() {
        return icon(
                "M12.5 8c-2.65 0-5.05.99-6.9 2.6L2 7v9h9l-3.62-3.62c1.39-1.16 3.16-1.88 5.12-1.88 3.54 0 6.55 2.31 7.6 5.5l2.37-.78C21.08 11.03 17.15 8 12.5 8z",
                "#9a3412",
                13
        );
    }

    static Node runIcon() {
        return icon(
                "M8 5v14l11-7z",
                "#ffffff",
                13
        );
    }

    static Node runScriptIcon() {
        return icon(
                "M4 6h9v2H4V6zm0 4h9v2H4v-2zm0 4h6v2H4v-2zm10-2v8l7-4-7-4z",
                "#1d4e78",
                13
        );
    }

    static Node clearIcon() {
        return icon(
                "M19 6.41L17.59 5 12 10.59 6.41 5 5 6.41 10.59 12 5 17.59 6.41 19 12 13.41 17.59 19 19 17.59 13.41 12z",
                "#475569",
                12
        );
    }

    static Node schemaIcon() {
        return icon(
                "M4 5h16v4H4V5zm0 6h7v8H4v-8zm9 0h7v8h-7v-8z",
                "#1d4e78",
                12
        );
    }

    static Node resultsIcon() {
        return icon(
                "M3 4h18v16H3V4zm2 4v3h14V8H5zm0 5v5h6v-5H5zm8 0v5h6v-5h-6z",
                "#0f766e",
                12
        );
    }

    static Node messagesIcon() {
        return icon(
                "M20 4H4c-1.1 0-2 .9-2 2v12c0 1.1.9 2 2 2h16c1.1 0 2-.9 2-2V6c0-1.1-.9-2-2-2zm-1 14H5c-.55 0-1-.45-1-1V9l6.29 3.93c1.05.66 2.37.66 3.42 0L20 9v8c0 .55-.45 1-1 1z",
                "#475569",
                12
        );
    }

    static Node historyIcon() {
        return icon(
                "M13 3a9 9 0 00-9 9H1l3.89 3.89.07.14L9 12H6a7 7 0 017-7 7 7 0 017 7 7 7 0 01-7 7c-1.93 0-3.68-.79-4.94-2.06l-1.42 1.42A8.954 8.954 0 0013 21a9 9 0 000-18zm-1 5v5l4.28 2.54.72-1.21-3.5-2.08V8H12z",
                "#1d4e78",
                12
        );
    }

    private static Node icon(String svgContent, String hexColor, double sizePx) {
        SVGPath path = new SVGPath();
        path.setContent(svgContent);
        path.setFill(Color.web(hexColor));
        double boundsWidth = Math.max(1.0, path.getBoundsInLocal().getWidth());
        double boundsHeight = Math.max(1.0, path.getBoundsInLocal().getHeight());
        double scale = sizePx / Math.max(boundsWidth, boundsHeight);
        path.setScaleX(scale);
        path.setScaleY(scale);

        StackPane box = new StackPane(path);
        box.setAlignment(Pos.CENTER);
        box.setMinSize(16, 16);
        box.setPrefSize(16, 16);
        box.setMaxSize(16, 16);
        return box;
    }
}
