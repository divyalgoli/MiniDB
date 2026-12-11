package com.minidb.planner;

import com.minidb.catalog.Catalog;
import com.minidb.catalog.Column;
import com.minidb.catalog.DataType;
import com.minidb.catalog.Schema;
import com.minidb.catalog.Value;
import com.minidb.sql.Parser;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PlannerTest {

    @TempDir
    Path tempDir;

    private final Planner planner = new Planner();

    @Test
    void translatesSqlTypesInfersProjectionSchemaAndDisambiguatesDuplicates() throws IOException {
        Path dbFile = tempDir.resolve("planner_proj.db");
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);

            PhysicalPlan createPlan = planner.plan(
                    Parser.parseStatement("CREATE TABLE items (id INTEGER NOT NULL, label VARCHAR(20), flag BOOL);"),
                    catalog
            );
            PhysicalPlan.CreateTablePlan create = assertInstanceOf(PhysicalPlan.CreateTablePlan.class, createPlan);
            catalog.createTable(create.tableName(), create.schema());

            PhysicalPlan selectPlan = planner.plan(
                    Parser.parseStatement("SELECT id, id, id + 1, label, '', label IS NULL FROM items;"),
                    catalog
            );
            PhysicalPlan.ProjectPlan proj = assertInstanceOf(PhysicalPlan.ProjectPlan.class, selectPlan);
            Schema out = proj.outputSchema();

            assertEquals(6, out.getColumnCount());
            assertEquals("id", out.getColumn(0).name());
            assertFalse(out.getColumn(0).nullable());

            assertEquals("id_2", out.getColumn(1).name());

            assertEquals("expression_3", out.getColumn(2).name());
            assertEquals(DataType.INT, out.getColumn(2).type());
            assertFalse(out.getColumn(2).nullable());

            assertEquals("label", out.getColumn(3).name());
            assertEquals(DataType.VARCHAR, out.getColumn(3).type());
            assertEquals(20, out.getColumn(3).maxLength());
            assertTrue(out.getColumn(3).nullable());

            assertEquals("expression_5", out.getColumn(4).name());
            assertEquals(1, out.getColumn(4).maxLength());
            assertFalse(out.getColumn(4).nullable());

            assertEquals("expression_6", out.getColumn(5).name());
            assertEquals(DataType.BOOLEAN, out.getColumn(5).type());
            assertFalse(out.getColumn(5).nullable());
        }
    }

    @Test
    void enforcesNullInferencePartialInsertAndUpdateValidationRules() throws IOException {
        Path dbFile = tempDir.resolve("planner_rules.db");
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);
            catalog.createTable("users", new Schema(List.of(
                    Column.notNull("id", DataType.INT),
                    Column.notNull("big", DataType.BIGINT),
                    Column.of("score", DataType.DOUBLE),
                    Column.varchar("name", 10, true)
            )));

            // Untyped NULL rejections
            assertThrows(PlanningException.class, () -> planner.plan(Parser.parseStatement("SELECT NULL FROM users;"), catalog));
            assertThrows(PlanningException.class, () -> planner.plan(Parser.parseStatement("SELECT * FROM users WHERE NULL;"), catalog));
            assertThrows(PlanningException.class, () -> planner.plan(Parser.parseStatement("SELECT * FROM users WHERE NULL = NULL;"), catalog));
            assertThrows(PlanningException.class, () -> planner.plan(Parser.parseStatement("SELECT -NULL FROM users;"), catalog));

            // Contextual NULL inference allowed
            assertInstanceOf(PhysicalPlan.ProjectPlan.class, planner.plan(
                    Parser.parseStatement("SELECT NULL IS NULL, NULL IS NOT NULL FROM users WHERE id = NULL OR NULL AND TRUE;"),
                    catalog
            ));

            // Partial INSERT fills nullable columns with typed NULL, rejects omitted NOT NULL
            PhysicalPlan.InsertPlan insert = assertInstanceOf(PhysicalPlan.InsertPlan.class, planner.plan(
                    Parser.parseStatement("INSERT INTO users (id, big) VALUES (1, 2);"),
                    catalog
            ));
            assertEquals(4, insert.rows().get(0).size());
            assertEquals(Value.ofNull(DataType.DOUBLE),
                    assertInstanceOf(BoundExpression.BoundLiteral.class, insert.rows().get(0).get(2)).value());
            assertEquals(Value.ofNull(DataType.VARCHAR),
                    assertInstanceOf(BoundExpression.BoundLiteral.class, insert.rows().get(0).get(3)).value());

            assertThrows(PlanningException.class, () -> planner.plan(
                    Parser.parseStatement("INSERT INTO users (id) VALUES (1);"), catalog
            ));
            assertThrows(PlanningException.class, () -> planner.plan(
                    Parser.parseStatement("INSERT INTO users (id, ID, big) VALUES (1, 2, 3);"), catalog
            ));
            assertThrows(PlanningException.class, () -> planner.plan(
                    Parser.parseStatement("INSERT INTO users (id, big) VALUES (id, 2);"), catalog
            ));

            // Narrowing conversions rejected; widening wrapped in BoundCast
            assertThrows(PlanningException.class, () -> planner.plan(
                    Parser.parseStatement("INSERT INTO users (id, big) VALUES (9000000000, 1);"), catalog
            ));
            assertThrows(PlanningException.class, () -> planner.plan(
                    Parser.parseStatement("UPDATE users SET id = score;"), catalog
            ));

            // Duplicate UPDATE targets rejected
            assertThrows(PlanningException.class, () -> planner.plan(
                    Parser.parseStatement("UPDATE users SET id = 1, ID = 2;"), catalog
            ));

            // Long.MIN_VALUE literal binding succeeds; positive 9223372036854775808 rejected
            PhysicalPlan.InsertPlan minLongInsert = assertInstanceOf(PhysicalPlan.InsertPlan.class, planner.plan(
                    Parser.parseStatement("INSERT INTO users (id, big) VALUES (1, -9223372036854775808);"),
                    catalog
            ));
            assertEquals(Value.ofBigInt(Long.MIN_VALUE),
                    assertInstanceOf(BoundExpression.BoundLiteral.class, minLongInsert.rows().get(0).get(1)).value());
            assertThrows(PlanningException.class, () -> planner.plan(
                    Parser.parseStatement("INSERT INTO users (id, big) VALUES (1, 9223372036854775808);"),
                    catalog
            ));
        }
    }
}
