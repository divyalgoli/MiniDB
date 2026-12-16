package com.minidb.tx;

/**
 * Lockable database resources managed by {@link LockManager} under Strict 2PL.
 */
public sealed interface LockResource permits LockResource.CatalogResource, LockResource.TableResource {

    CatalogResource CATALOG = new CatalogResource();

    static TableResource table(int tableId) {
        return new TableResource(tableId);
    }

    record CatalogResource() implements LockResource {
        @Override
        public String toString() {
            return "CATALOG";
        }
    }

    record TableResource(int tableId) implements LockResource {
        public TableResource {
            if (tableId < 1) {
                throw new IllegalArgumentException("tableId must be >= 1, got " + tableId);
            }
        }

        @Override
        public String toString() {
            return "TABLE(" + tableId + ")";
        }
    }
}
