package com.minidb.tx;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Optional;
import java.util.zip.CRC32;

/**
 * Immutable 40-byte WAL header slot stored at offsets {@code 0} and {@code 4096}.
 */
record WalHeader(
        int version,
        long generation,
        long firstLSN,
        long checkpointLSN,
        int reserved,
        int crc32
) {

    static final byte[] MAGIC_BYTES = "MWAL".getBytes(StandardCharsets.US_ASCII); // 0x4D, 0x57, 0x41, 0x4C
    static final int FORMAT_VERSION = 1;

    private static final int MAGIC_OFFSET = 0;
    private static final int VERSION_OFFSET = 4;
    private static final int GENERATION_OFFSET = 8;
    private static final int FIRST_LSN_OFFSET = 16;
    private static final int CHECKPOINT_LSN_OFFSET = 24;
    private static final int RESERVED_OFFSET = 32;
    private static final int CRC_OFFSET = 36;

    WalHeader {
        if (version != FORMAT_VERSION) {
            throw new IllegalArgumentException("Unsupported WAL version: " + version);
        }
        if (generation < 1) {
            throw new IllegalArgumentException("generation must be >= 1, got " + generation);
        }
        if (firstLSN < LogSequenceNumber.INITIAL_LSN) {
            throw new IllegalArgumentException("firstLSN must be >= " + LogSequenceNumber.INITIAL_LSN);
        }
        if (checkpointLSN != 0L && checkpointLSN < firstLSN) {
            throw new IllegalArgumentException(
                    "checkpointLSN (" + checkpointLSN + ") must be 0 or >= firstLSN (" + firstLSN + ")"
            );
        }
    }

    static WalHeader create(long generation, long firstLSN, long checkpointLSN) {
        WalHeader draft = new WalHeader(FORMAT_VERSION, generation, firstLSN, checkpointLSN, 0, 0);
        byte[] encoded = draft.encodeSlotBytes();
        int crc = ByteBuffer.wrap(encoded).order(ByteOrder.LITTLE_ENDIAN).getInt(CRC_OFFSET);
        return new WalHeader(FORMAT_VERSION, generation, firstLSN, checkpointLSN, 0, crc);
    }

    byte[] encodeSlotBytes() {
        byte[] bytes = new byte[LogSequenceNumber.HEADER_SLOT_SIZE];
        ByteBuffer buf = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        System.arraycopy(MAGIC_BYTES, 0, bytes, MAGIC_OFFSET, MAGIC_BYTES.length);
        buf.putInt(VERSION_OFFSET, version);
        buf.putLong(GENERATION_OFFSET, generation);
        buf.putLong(FIRST_LSN_OFFSET, firstLSN);
        buf.putLong(CHECKPOINT_LSN_OFFSET, checkpointLSN);
        buf.putInt(RESERVED_OFFSET, reserved);

        CRC32 crc = new CRC32();
        crc.update(bytes, 0, CRC_OFFSET);
        int crcVal = (int) crc.getValue();
        buf.putInt(CRC_OFFSET, crcVal);
        return bytes;
    }

    static Optional<WalHeader> decodeIfValid(byte[] slotBytes) {
        Objects.requireNonNull(slotBytes, "slotBytes must not be null");
        if (slotBytes.length != LogSequenceNumber.HEADER_SLOT_SIZE) {
            return Optional.empty();
        }
        for (int i = 0; i < MAGIC_BYTES.length; i++) {
            if (slotBytes[MAGIC_OFFSET + i] != MAGIC_BYTES[i]) {
                return Optional.empty();
            }
        }
        ByteBuffer buf = ByteBuffer.wrap(slotBytes).order(ByteOrder.LITTLE_ENDIAN);
        int version = buf.getInt(VERSION_OFFSET);
        long generation = buf.getLong(GENERATION_OFFSET);
        long firstLSN = buf.getLong(FIRST_LSN_OFFSET);
        long checkpointLSN = buf.getLong(CHECKPOINT_LSN_OFFSET);
        int reserved = buf.getInt(RESERVED_OFFSET);
        int storedCrc = buf.getInt(CRC_OFFSET);

        if (version != FORMAT_VERSION || generation < 1 || reserved != 0) {
            return Optional.empty();
        }
        if (firstLSN < LogSequenceNumber.INITIAL_LSN) {
            return Optional.empty();
        }
        if (checkpointLSN != 0L && checkpointLSN < firstLSN) {
            return Optional.empty();
        }

        CRC32 crc = new CRC32();
        crc.update(slotBytes, 0, CRC_OFFSET);
        if ((int) crc.getValue() != storedCrc) {
            return Optional.empty();
        }
        return Optional.of(new WalHeader(version, generation, firstLSN, checkpointLSN, reserved, storedCrc));
    }

    record Selection(WalHeader header, int activeSlot) {
    }

    static WalHeader selectActive(byte[] slot0Bytes, byte[] slot1Bytes) throws IOException {
        return selectActiveWithSlot(slot0Bytes, slot1Bytes).header();
    }

    static Selection selectActiveWithSlot(byte[] slot0Bytes, byte[] slot1Bytes) throws IOException {
        Optional<WalHeader> h0 = slot0Bytes == null ? Optional.empty() : decodeIfValid(slot0Bytes);
        Optional<WalHeader> h1 = slot1Bytes == null ? Optional.empty() : decodeIfValid(slot1Bytes);

        if (h0.isPresent() && h1.isPresent()) {
            WalHeader a = h0.get();
            WalHeader b = h1.get();
            if (a.generation() == b.generation()) {
                if (!a.equals(b)) {
                    throw new IOException("Corrupted WAL headers: conflicting slots with equal generation " + a.generation());
                }
                return new Selection(a, 0);
            }
            return a.generation() > b.generation() ? new Selection(a, 0) : new Selection(b, 1);
        }
        if (h0.isPresent()) {
            return new Selection(h0.get(), 0);
        }
        if (h1.isPresent()) {
            return new Selection(h1.get(), 1);
        }
        throw new IOException("Corrupted WAL file: both header slots are invalid");
    }
}
