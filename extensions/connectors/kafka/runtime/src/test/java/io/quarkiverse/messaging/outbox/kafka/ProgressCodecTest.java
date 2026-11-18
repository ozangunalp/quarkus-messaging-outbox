package io.quarkiverse.messaging.outbox.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import org.junit.jupiter.api.Test;

class ProgressCodecTest {

    @Test
    void roundTripsSeqsInAnyOrder() {
        assertThat(ProgressCodec.decode(ProgressCodec.encode(List.of(42L, 7L, 1000L, 8L))))
                .containsExactly(7L, 8L, 42L, 1000L);
    }

    @Test
    void roundTripsASingleSeqAndLargeGaps() {
        assertThat(ProgressCodec.decode(ProgressCodec.encode(List.of(5L)))).containsExactly(5L);
        List<Long> wide = List.of(0L, 127L, 128L, 16_384L, Long.MAX_VALUE / 2, Long.MAX_VALUE);
        assertThat(ProgressCodec.decode(ProgressCodec.encode(wide))).containsExactlyElementsOf(wide);
    }

    @Test
    void encodesNothingAsAnEmptyArray() {
        assertThat(ProgressCodec.encode(List.of())).isEmpty();
    }

    @Test
    void staysWithinTheBoundHasRoomForUses() {
        // hasRoomFor adds HEADER_BYTES for the first seq and gapBytesAtMost(seq) for each next one.
        Set<Long> seqs = new TreeSet<>();
        int bound = 0;
        for (long seq = 1_000_000; seq < 1_000_500; seq += 3) {
            bound += seqs.isEmpty() ? ProgressCodec.HEADER_BYTES : ProgressCodec.gapBytesAtMost(seq);
            seqs.add(seq);
        }
        assertThat(ProgressCodec.encode(seqs).length).isLessThanOrEqualTo(bound);
    }

    @Test
    void refusesAnUnknownVersion() {
        byte[] encoded = ProgressCodec.encode(List.of(1L, 2L));
        encoded[0] = 99;
        assertThatThrownBy(() -> ProgressCodec.decode(encoded))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("99");
    }
}
