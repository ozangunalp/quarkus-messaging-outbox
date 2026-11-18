package io.quarkiverse.messaging.outbox.it;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.quarkus.test.junit.QuarkusTest;

/**
 * The failures exactly-once is about: the relay forgets a batch after Kafka committed it, and another producer
 * takes the transactional id over. Records come back after their claims expire (3 s in these channels).
 */
@QuarkusTest
public class KafkaExactlyOnceRecoveryTest {

    @Test
    void crashBetweenCommitAndDeleteSendsNothingAgain() {
        List<String> expected = send("crash-test", "crash-", 5);

        // The first commit is followed by the crash: its records stay in the table until they are claimed again,
        // and then the progress read on open() settles them instead of sending them.
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertThat(crashes()).isEqualTo(1);
            assertThat(pending("crash-test")).isZero();
            assertThat(received("crash-test")).hasSameSizeAs(expected);
        });
        // A record sent again would arrive after its row is gone: give it time to show up.
        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(received("crash-test")).hasSameSizeAs(expected));

        assertThat(received("crash-test")).containsExactlyElementsOf(expected);
        assertThat(outboxIds("crash-test")).doesNotHaveDuplicates().hasSameSizeAs(expected);
    }

    @Test
    void takeoverFencesTheProducerAndSendsNothingTwice() {
        List<String> expected = new ArrayList<>(send("fence-test", "fence-a-", 3));
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(received("fence-test")).hasSameSizeAs(expected));

        // Another producer takes the transactional id: the relay's producer is fenced.
        given().when().post("/recovery/fence").then().statusCode(204);

        // The fenced relay fails to send, forgets what it holds, and opens a new producer, which fences the other
        // one in turn. These records arrive once, after the first ones.
        expected.addAll(send("fence-test", "fence-b-", 3));
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertThat(pending("fence-test")).isZero();
            assertThat(received("fence-test")).hasSameSizeAs(expected);
        });
        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(received("fence-test")).hasSameSizeAs(expected));

        assertThat(received("fence-test")).containsExactlyElementsOf(expected);
        assertThat(outboxIds("fence-test")).doesNotHaveDuplicates().hasSameSizeAs(expected);
    }

    @Test
    void sendRejectedAfterItsAckIsRetriedThenParkedWithoutBreakingTheBatch() {
        // The producer rejects the record over max.request.size in its send callback, after the delivery acked it:
        // commit() reports it, the batch is aborted, and the record is parked after its second attempt.
        List<String> expected = new ArrayList<>();
        expected.addAll(send("oversize-test", "small-a-", 1));
        given().queryParam("msg", "big-" + "x".repeat(2048))
                .when().post("/recovery/oversize-test/send")
                .then().statusCode(204);
        expected.addAll(send("oversize-test", "small-b-", 1));

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertThat(received("oversize-test")).hasSameSizeAs(expected);
            // Only the parked record is left, with both of its attempts counted.
            assertThat(attempts("oversize-test")).containsExactly(2);
        });
        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(received("oversize-test")).hasSameSizeAs(expected));

        // The records the aborted transactions carried are not seen by a read_committed consumer.
        assertThat(received("oversize-test")).containsExactlyElementsOf(expected);
        assertThat(outboxIds("oversize-test")).doesNotHaveDuplicates().hasSameSizeAs(expected);
    }

    @Test
    void transactionOpenOnTheProgressTopicDelaysTheReadInsteadOfHidingTheProgress() {
        // A first batch opens the delivery, which reads the progress before anything holds the topic.
        List<String> expected = new ArrayList<>(send("lso-test", "lso-warmup-", 1));
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(received("lso-test")).hasSameSizeAs(expected));

        // A transaction left open on the progress partition holds its last stable offset back. The progress of the
        // next batch is committed above that offset: a read_committed read that stopped there would miss it, find
        // the warm-up's progress instead, and send the batch again.
        given().when().post("/recovery/lso/hold").then().statusCode(204);
        try {
            for (int i = 0; i < 5; i++) {
                expected.add("lso-" + i);
            }
            given().queryParam("prefix", "lso-").queryParam("count", 5)
                    .when().post("/recovery/lso-test/send-all")
                    .then().statusCode(204);

            // That batch is committed, then the relay forgets it: its records come back after their claims expire,
            // and open() cannot read the progress while the transaction stays open.
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                assertThat(lsoCrashes()).isEqualTo(1);
                assertThat(received("lso-test")).hasSameSizeAs(expected);
            });
            await().during(Duration.ofSeconds(8)).atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                assertThat(received("lso-test")).hasSameSizeAs(expected);
                assertThat(pending("lso-test")).isEqualTo(5);
            });
        } finally {
            // Also when an assertion above fails, so that the transaction never stays open. No status check here:
            // it would hide the failure that brought the test here.
            given().when().post("/recovery/lso/release");
        }

        // Once it ends, the progress is read, and the records are settled instead of sent again.
        await().atMost(Duration.ofSeconds(60))
                .untilAsserted(() -> assertThat(pending("lso-test")).isZero());
        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(received("lso-test")).hasSameSizeAs(expected));

        assertThat(received("lso-test")).containsExactlyElementsOf(expected);
        assertThat(outboxIds("lso-test")).doesNotHaveDuplicates().hasSameSizeAs(expected);
    }

    private static int lsoCrashes() {
        return Integer.parseInt(given().when().get("/recovery/lso/crashes")
                .then().statusCode(200).extract().body().asString());
    }

    private static List<String> send(String channel, String prefix, int count) {
        List<String> sent = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String msg = prefix + i;
            given().queryParam("msg", msg)
                    .when().post("/recovery/" + channel + "/send")
                    .then().statusCode(204);
            sent.add(msg);
        }
        return sent;
    }

    private static List<String> received(String channel) {
        return given().when().get("/recovery/" + channel + "/received")
                .then().statusCode(200).extract().jsonPath().getList(".", String.class);
    }

    private static List<String> outboxIds(String channel) {
        return given().when().get("/recovery/" + channel + "/received/outbox-ids")
                .then().statusCode(200).extract().jsonPath().getList(".", String.class);
    }

    private static long pending(String channel) {
        return Long.parseLong(given().when().get("/recovery/" + channel + "/pending")
                .then().statusCode(200).extract().body().asString());
    }

    private static List<Integer> attempts(String channel) {
        return given().when().get("/recovery/" + channel + "/attempts")
                .then().statusCode(200).extract().jsonPath().getList(".", Integer.class);
    }

    private static int crashes() {
        return Integer.parseInt(given().when().get("/recovery/crashes")
                .then().statusCode(200).extract().body().asString());
    }
}
