package com.minidb.storage;

import java.io.IOException;
import java.nio.file.Path;

/**
 * Child-process side of the database lock tests. {@code try <db>} prints OPENED or REJECTED.
 * {@code hold <db>} prints HELD, waits for a line on standard input, closes and prints CLOSED.
 */
public final class LockProbe {

    private LockProbe() {
    }

    public static void main(String[] args) throws IOException {
        try (DiskManager disk = new DiskManager(Path.of(args[1]))) {
            if (args[0].equals("hold")) {
                System.out.println("HELD");
                System.out.flush();
                System.in.read();
            } else {
                System.out.println("OPENED");
            }
        } catch (IOException ex) {
            System.out.println("REJECTED " + ex.getMessage());
            return;
        }
        if (args[0].equals("hold")) {
            System.out.println("CLOSED");
        }
    }
}
