package io.quarkiverse.messaging.outbox.kafka;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;
import java.util.Set;
import java.util.TreeSet;

/**
 * The progress of a committed batch: the seqs of its records. A version byte, the first seq in 8 bytes, then the gap
 * to each next seq as a varint.
 */
final class ProgressCodec {

    static final byte VERSION = 1;
    /** The bytes of the version and the first seq. */
    static final int HEADER_BYTES = 1 + Long.BYTES;
    /** The most bytes of a varint: 7 bits of a long per byte. */
    private static final int MAX_VARLONG_BYTES = 10;

    private ProgressCodec() {
    }

    /** The encoded seqs, in any order; an empty byte array for none. */
    static byte[] encode(Collection<Long> seqs) {
        if (seqs.isEmpty()) {
            return new byte[0];
        }
        TreeSet<Long> sorted = new TreeSet<>(seqs);
        ByteBuffer buf = ByteBuffer.allocate(HEADER_BYTES + (sorted.size() - 1) * MAX_VARLONG_BYTES);
        buf.put(VERSION);
        long prev = sorted.first();
        buf.putLong(prev);
        for (long seq : sorted.tailSet(prev, false)) {
            putVarLong(buf, seq - prev);
            prev = seq;
        }
        return Arrays.copyOf(buf.array(), buf.position());
    }

    static Set<Long> decode(byte[] encoded) {
        ByteBuffer buf = ByteBuffer.wrap(encoded);
        byte version = buf.get();
        if (version != VERSION) {
            throw new IllegalArgumentException("Unsupported progress version: " + version);
        }
        Set<Long> seqs = new TreeSet<>();
        long seq = buf.getLong();
        seqs.add(seq);
        while (buf.hasRemaining()) {
            seq += getVarLong(buf);
            seqs.add(seq);
        }
        return seqs;
    }

    /** An upper bound of the bytes a seq adds after the first: its gap to the previous one is never larger. */
    static int gapBytesAtMost(long seq) {
        int size = 0;
        do {
            size++;
            seq >>>= 7;
        } while (seq != 0);
        return size;
    }

    private static void putVarLong(ByteBuffer buf, long value) {
        while ((value & ~0x7FL) != 0) {
            buf.put((byte) ((value & 0x7F) | 0x80));
            value >>>= 7;
        }
        buf.put((byte) value);
    }

    private static long getVarLong(ByteBuffer buf) {
        long result = 0;
        int shift = 0;
        byte b;
        do {
            b = buf.get();
            result |= (long) (b & 0x7F) << shift;
            shift += 7;
        } while ((b & 0x80) != 0);
        return result;
    }
}
