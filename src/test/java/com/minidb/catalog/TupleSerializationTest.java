package com.minidb.catalog;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class TupleSerializationTest {

    @Test
    void serializesAndDeserializesAllTypesAndNulls() {
        Schema schema = new Schema(List.of(
                Column.notNull("id", DataType.INT),
                Column.of("big", DataType.BIGINT),
                Column.of("score", DataType.DOUBLE),
                Column.notNull("flag", DataType.BOOLEAN),
                Column.varchar("title", 64, true),
                Column.varchar("empty_str", 16, true)
        ));

        Tuple t1 = Tuple.of(
                schema,
                Value.ofInt(7),
                Value.ofBigInt(-123_456_789_012L),
                Value.ofDouble(98.625),
                Value.ofBoolean(true),
                Value.ofVarchar("MiniDB-\u03BB-\u6570\u636E"),
                Value.ofVarchar("")
        );

        Tuple roundTrip1 = Tuple.deserialize(t1.serialize(), schema);
        assertEquals(t1, roundTrip1);
        assertEquals("MiniDB-\u03BB-\u6570\u636E", roundTrip1.getValue("title").asString());

        Tuple t2 = Tuple.of(
                schema,
                Value.ofInt(8),
                Value.ofNull(DataType.BIGINT),
                Value.ofNull(DataType.DOUBLE),
                Value.ofBoolean(false),
                Value.ofNull(DataType.VARCHAR),
                Value.ofVarchar("ok")
        );

        Tuple roundTrip2 = Tuple.deserialize(t2.serialize(), schema);
        assertEquals(t2, roundTrip2);
    }

    @Test
    void multiByteNullBitmapRoundTripsCleanly() {
        List<Column> cols = new ArrayList<>();
        List<Value> vals = new ArrayList<>();
        for (int i = 0; i < 11; i++) {
            cols.add(Column.of("c" + i, DataType.INT));
            vals.add(i % 2 == 0 ? Value.ofInt(i * 10) : Value.ofNull(DataType.INT));
        }
        Schema schema = new Schema(cols);
        Tuple original = new Tuple(schema, vals);

        byte[] bytes = original.serialize();
        Tuple decoded = Tuple.deserialize(bytes, schema);
        assertEquals(original, decoded);

        // Set unused padding bit 7 in last bitmap byte (11 cols -> 3 bits in byte 1).
        byte[] badBitmap = bytes.clone();
        badBitmap[1] |= (byte) 0x80;
        assertThrows(IllegalStateException.class, () -> Tuple.deserialize(badBitmap, schema));
    }

    @Test
    void enforcesSchemaConstraintsAndRejectsCorruptPayloadsAndMalformedUtf8() {
        Schema schema = new Schema(List.of(
                Column.notNull("id", DataType.INT),
                Column.notNull("flag", DataType.BOOLEAN),
                Column.varchar("name", 5, true)
        ));

        // Constructor constraint rejections.
        assertThrows(IllegalArgumentException.class, () -> Tuple.of(schema, Value.ofInt(1)));
        assertThrows(IllegalArgumentException.class, () -> Tuple.of(
                schema, Value.ofNull(DataType.INT), Value.ofBoolean(true), Value.ofVarchar("a")
        ));
        assertThrows(IllegalArgumentException.class, () -> Tuple.of(
                schema, Value.ofBigInt(1L), Value.ofBoolean(true), Value.ofVarchar("a")
        ));
        assertThrows(IllegalArgumentException.class, () -> Tuple.of(
                schema, Value.ofInt(1), Value.ofBoolean(true), Value.ofVarchar("too_long")
        ));

        byte[] valid = Tuple.of(schema, Value.ofInt(1), Value.ofBoolean(true), Value.ofVarchar("abc")).serialize();

        // Corrupt BOOLEAN byte (1 byte bitmap + 4 byte INT -> index 5).
        byte[] badBool = valid.clone();
        badBool[5] = 2;
        assertThrows(IllegalStateException.class, () -> Tuple.deserialize(badBool, schema));

        // Corrupt VARCHAR length exceeding maxLength.
        byte[] badLen = valid.clone();
        ByteBuffer.wrap(badLen).order(ByteOrder.LITTLE_ENDIAN).putInt(6, 999);
        assertThrows(IllegalStateException.class, () -> Tuple.deserialize(badLen, schema));

        // Malformed UTF-8 bytes in VARCHAR payload (index 10..12).
        byte[] badUtf8 = valid.clone();
        badUtf8[10] = (byte) 0x80;
        badUtf8[11] = (byte) 0xFF;
        assertThrows(IllegalStateException.class, () -> Tuple.deserialize(badUtf8, schema));

        // Truncated payload.
        byte[] truncated = new byte[valid.length - 1];
        System.arraycopy(valid, 0, truncated, 0, truncated.length);
        assertThrows(IllegalStateException.class, () -> Tuple.deserialize(truncated, schema));

        // Trailing garbage.
        byte[] trailing = new byte[valid.length + 1];
        System.arraycopy(valid, 0, trailing, 0, valid.length);
        assertThrows(IllegalStateException.class, () -> Tuple.deserialize(trailing, schema));

        // NULL bit set for NOT NULL column 0.
        byte[] nullViolation = valid.clone();
        nullViolation[0] |= 0x01;
        assertThrows(IllegalStateException.class, () -> Tuple.deserialize(nullViolation, schema));
    }
}
