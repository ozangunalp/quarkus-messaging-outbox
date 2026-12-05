package io.quarkiverse.messaging.outbox.it.reactive;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.quarkiverse.messaging.outbox.it.reactive.OptimisticReactiveResource.Mode;
import io.quarkus.test.junit.QuarkusTest;

/**
 * Optimistic mode with Hibernate Reactive, end to end: the decision taken in {@code send()}, the held record, and
 * the end of the hold.
 */
@QuarkusTest
public class ReactiveOptimisticTest {

    @Test
    void acked_noRecordIsWritten() {
        reset(Mode.ACK);
        send("/optimistic/send", "acked");

        assertThat(rows()).isEmpty();
        // Nothing for the relay to send again.
        await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(3))
                .untilAsserted(() -> assertThat(list("/optimistic/delivered")).containsExactly("acked"));
    }

    @Test
    void nacked_theRelaySendsTheRecord() {
        reset(Mode.NACK_FIRST);
        send("/optimistic/send", "nacked");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(list("/optimistic/received")).containsExactly("nacked");
            assertThat(rows()).isEmpty();
        });
        assertThat(list("/optimistic/delivered")).containsExactly("nacked", "nacked");
    }

    @Test
    void noOutcome_theRecordIsHeld_andTheAckDeletesIt() {
        reset(Mode.HOLD);
        send("/optimistic/send", "held");

        assertThat(rows()).singleElement().asString().startsWith("hold-");
        // The relay leaves a held record alone, over several polls.
        await().during(Duration.ofMillis(1500)).atMost(Duration.ofSeconds(3))
                .untilAsserted(() -> assertThat(list("/optimistic/delivered")).containsExactly("held"));

        post("/optimistic/ack-held");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(rows()).isEmpty());
        assertThat(list("/optimistic/delivered")).containsExactly("held");
    }

    @Test
    void noOutcome_thenANack_theRelaySendsTheRecord() {
        reset(Mode.HOLD);
        send("/optimistic/send", "late-nack");
        assertThat(rows()).singleElement().asString().startsWith("hold-");

        given().queryParam("mode", Mode.ACK).when().post("/optimistic/mode").then().statusCode(204);
        post("/optimistic/nack-held");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(list("/optimistic/received")).containsExactly("late-nack");
            assertThat(rows()).isEmpty();
        });
    }

    @Test
    void reactiveTransactional_noOutcome_theRecordIsHeld_andTheAckDeletesIt() {
        reset(Mode.HOLD);
        send("/optimistic/transactional/send", "tx-held");

        assertThat(rows()).singleElement().asString().startsWith("hold-");
        post("/optimistic/ack-held");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(rows()).isEmpty());
        assertThat(list("/optimistic/delivered")).containsExactly("tx-held");
    }

    @Test
    void withoutATransaction_anAckWritesNoRecord() {
        reset(Mode.ACK);
        send("/optimistic/send-without-transaction", "no-tx");

        assertThat(rows()).isEmpty();
        assertThat(list("/optimistic/received")).containsExactly("no-tx");
    }

    @Test
    void withoutATransaction_noOutcomeWritesTheRecordHeld() {
        reset(Mode.HOLD);
        send("/optimistic/send-without-transaction", "no-tx-held");

        assertThat(rows()).singleElement().asString().startsWith("hold-");
        post("/optimistic/ack-held");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(rows()).isEmpty());
    }

    @Test
    void nackedThenRolledBack_theRecordIsGone_andNothingIsSentAgain() {
        reset(Mode.NACK_FIRST);
        given().queryParam("msg", "rolled-back")
                .when().post("/optimistic/send-with-entity-rollback")
                .then().statusCode(500);

        await().during(Duration.ofMillis(1500)).atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
            assertThat(list("/optimistic/delivered")).containsExactly("rolled-back");
            assertThat(rows()).isEmpty();
        });
    }

    private static void reset(Mode mode) {
        given().queryParam("mode", mode).when().post("/optimistic/reset").then().statusCode(204);
    }

    private static void send(String path, String msg) {
        given().queryParam("msg", msg).when().post(path).then().statusCode(204);
    }

    private static void post(String path) {
        given().when().post(path).then().statusCode(204);
    }

    private static List<String> list(String path) {
        return given().when().get(path).then().statusCode(200).extract().jsonPath().getList(".", String.class);
    }

    private static List<String> rows() {
        return list("/optimistic/rows");
    }
}
