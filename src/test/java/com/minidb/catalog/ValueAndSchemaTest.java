package com.minidb.catalog;

import com.minidb.common.Constants;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ValueAndSchemaTest {

    @Test
    void stableDataTypeCodesRoundTripAndRejectUnknownCodes() {
        assertEquals((byte) 1, DataType.INT.getCode());
        assertEquals((byte) 2, DataType.BIGINT.getCode());
        assertEquals((byte) 3, DataType.DOUBLE.getCode());
        assertEquals((byte) 4, DataType.BOOLEAN.getCode());
        assertEquals((byte) 5, DataType.VARCHAR.getCode());

        for (DataType type : DataType.values()) {
            assertEquals(type, DataType.fromCode(type.getCode()));
        }

        assertThrows(IllegalArgumentException.class, () -> DataType.fromCode((byte) 0));
        assertThrows(IllegalArgumentException.class, () -> DataType.fromCode((byte) 99));
        assertThrows(IllegalArgumentException.class, () -> DataType.fromCode((byte) -1));
    }

    @Test
    void valueSupportsAllTypesNullsAndTypeChecks() {
        Value i = Value.ofInt(42);
        Value b = Value.ofBigInt(9_000_000_000L);
        Value d = Value.ofDouble(3.14);
        Value bool = Value.ofBoolean(true);
        Value s = Value.ofVarchar("hello");
        Value nullInt = Value.ofNull(DataType.INT);

        assertEquals(42, i.asInt());
        assertEquals(9_000_000_000L, b.asLong());
        assertEquals(3.14, d.asDouble());
        assertTrue(bool.asBoolean());
        assertEquals("hello", s.asString());

        assertTrue(nullInt.isNull());
        assertEquals(DataType.INT, nullInt.getType());
        assertThrows(IllegalStateException.class, nullInt::asInt);
        assertThrows(IllegalStateException.class, i::asLong);
        assertThrows(IllegalArgumentException.class, () -> i.compareTo(b));
        assertThrows(IllegalStateException.class, () -> i.compareTo(nullInt));
        assertThrows(IllegalStateException.class, () -> nullInt.compareTo(i));
        assertThrows(IllegalArgumentException.class, () -> Value.ofVarchar("\uD800"));
    }

    @Test
    void doubleOrderingAndEqualityAreConsistentAcrossSpecialValues() {
        List<Value> ordered = List.of(
                Value.ofDouble(Double.NEGATIVE_INFINITY),
                Value.ofDouble(-10.5),
                Value.ofDouble(-0.0),
                Value.ofDouble(+0.0),
                Value.ofDouble(10.5),
                Value.ofDouble(Double.POSITIVE_INFINITY),
                Value.ofDouble(Double.NaN)
        );

        for (int i = 0; i < ordered.size(); i++) {
            for (int j = 0; j < ordered.size(); j++) {
                Value a = ordered.get(i);
                Value b = ordered.get(j);
                int cmp = a.compareTo(b);
                assertEquals(Integer.compare(i, j), Integer.signum(cmp));
                assertEquals(cmp == 0, a.equals(b));
                if (a.equals(b)) {
                    assertEquals(a.hashCode(), b.hashCode());
                }
            }
        }

        // Canonical NaN consistency across distinct NaN bit patterns.
        Value nan1 = Value.ofDouble(Double.NaN);
        Value nan2 = Value.ofDouble(Double.longBitsToDouble(0x7ff8000000000001L));
        assertEquals(0, nan1.compareTo(nan2));
        assertEquals(nan1, nan2);
        assertEquals(nan1.hashCode(), nan2.hashCode());
    }

    @Test
    void schemaEqualityCoversOrderNormalizedNamesTypesLengthsAndNullability() {
        Schema base = new Schema(List.of(
                Column.notNull("id", DataType.INT),
                Column.varchar("Name", 64, false),
                Column.of("score", DataType.DOUBLE)
        ));
        Schema sameDifferentCase = new Schema(List.of(
                Column.notNull("ID", DataType.INT),
                Column.varchar("name", 64, false),
                Column.of("SCORE", DataType.DOUBLE)
        ));
        Schema differentOrder = new Schema(List.of(
                Column.varchar("Name", 64, false),
                Column.notNull("id", DataType.INT),
                Column.of("score", DataType.DOUBLE)
        ));
        Schema differentName = new Schema(List.of(
                Column.notNull("user_id", DataType.INT),
                Column.varchar("Name", 64, false),
                Column.of("score", DataType.DOUBLE)
        ));
        Schema differentType = new Schema(List.of(
                Column.notNull("id", DataType.BIGINT),
                Column.varchar("Name", 64, false),
                Column.of("score", DataType.DOUBLE)
        ));
        Schema differentLength = new Schema(List.of(
                Column.notNull("id", DataType.INT),
                Column.varchar("Name", 128, false),
                Column.of("score", DataType.DOUBLE)
        ));
        Schema differentNullable = new Schema(List.of(
                Column.of("id", DataType.INT),
                Column.varchar("Name", 64, false),
                Column.of("score", DataType.DOUBLE)
        ));

        assertEquals(base, sameDifferentCase);
        assertEquals(base.hashCode(), sameDifferentCase.hashCode());
        assertNotEquals(base, differentOrder);
        assertNotEquals(base, differentName);
        assertNotEquals(base, differentType);
        assertNotEquals(base, differentLength);
        assertNotEquals(base, differentNullable);

        assertEquals(1, base.getColumnIndex("NAME"));
        assertTrue(base.hasColumn("score"));
        assertFalse(base.hasColumn("missing"));
    }

    @Test
    void schemaRoundTripPreservesEqualityAndRejectsCorruptBytesAndMalformedUtf8() {
        Schema original = new Schema(List.of(
                Column.notNull("id", DataType.INT),
                Column.of("big_id", DataType.BIGINT),
                Column.of("ratio", DataType.DOUBLE),
                Column.notNull("active", DataType.BOOLEAN),
                Column.varchar("label_utf8", 255, true)
        ));

        byte[] encoded = original.toBytes();
        Schema decoded = Schema.fromBytes(encoded);
        assertEquals(original, decoded);
        assertEquals(original.hashCode(), decoded.hashCode());

        // Corrupt type code inside serialized schema.
        byte[] badType = encoded.clone();
        // Skip columnCount(4) + nameLen(4) + "id"(2) -> type byte at index 10.
        badType[10] = 77;
        assertThrows(IllegalStateException.class, () -> Schema.fromBytes(badType));

        // Malformed UTF-8 bytes in column name ("id" at index 8..9).
        byte[] badUtf8 = encoded.clone();
        badUtf8[8] = (byte) 0xFF;
        badUtf8[9] = (byte) 0xFE;
        assertThrows(IllegalStateException.class, () -> Schema.fromBytes(badUtf8));

        // Trailing garbage byte.
        byte[] trailing = new byte[encoded.length + 1];
        System.arraycopy(encoded, 0, trailing, 0, encoded.length);
        assertThrows(IllegalStateException.class, () -> Schema.fromBytes(trailing));

        // Corrupt columnCount header.
        byte[] badCount = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(100).array();
        assertThrows(IllegalStateException.class, () -> Schema.fromBytes(badCount));

        // Validation guards on Column & Schema construction.
        assertThrows(IllegalArgumentException.class, () -> Column.of("s", DataType.VARCHAR));
        assertThrows(IllegalArgumentException.class, () -> Column.varchar("s", 0, true));
        assertThrows(IllegalArgumentException.class, () -> Column.varchar("s", Constants.PAGE_SIZE + 1, true));
        assertThrows(IllegalArgumentException.class, () -> new Schema(List.of()));
        assertThrows(IllegalArgumentException.class, () -> new Schema(List.of(
                Column.of("a", DataType.INT),
                Column.of("A", DataType.BIGINT)
        )));
    }
}
