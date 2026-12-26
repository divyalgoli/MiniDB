package com.minidb.index;

import com.minidb.catalog.DataType;
import com.minidb.common.RID;

import java.util.Objects;

/**
 * Runtime index handle pairing persisted {@link IndexMetadata}, its catalog {@link RID},
 * its {@link BPlusTree}, and its runtime usability status.
 */
public final class IndexInfo {

    private final RID catalogRid;
    private final BPlusTree tree;

    private volatile IndexMetadata metadata;
    private volatile boolean usable;

    IndexInfo(IndexMetadata metadata, RID catalogRid, BPlusTree tree) {
        this.metadata = Objects.requireNonNull(metadata, "metadata must not be null");
        this.catalogRid = Objects.requireNonNull(catalogRid, "catalogRid must not be null");
        this.tree = Objects.requireNonNull(tree, "tree must not be null");
        this.usable = true;
    }

    public IndexMetadata metadata() {
        return metadata;
    }

    public int indexId() {
        return metadata.indexId();
    }

    public String name() {
        return metadata.indexName();
    }

    public int tableId() {
        return metadata.tableId();
    }

    public int columnIndex() {
        return metadata.columnIndex();
    }

    public DataType keyType() {
        return metadata.keyType();
    }

    public int rootPageId() {
        return metadata.rootPageId();
    }

    public RID catalogRid() {
        return catalogRid;
    }

    public BPlusTree tree() {
        return tree;
    }

    public boolean isUsable() {
        return usable && !tree.isUnusable();
    }

    void updateRootPageId(int newRootPageId) {
        this.metadata = metadata.withRootPageId(newRootPageId);
    }

    void markUnusable() {
        this.usable = false;
        this.tree.markUnusable();
    }

    void markInconsistentOnly() {
        this.usable = false;
    }
}
