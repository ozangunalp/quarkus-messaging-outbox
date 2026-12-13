package io.quarkiverse.messaging.outbox.it.reactive;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.quarkus.test.junit.QuarkusTest;

/**
 * Locked writes on the Hibernate Reactive store: the lock is a native query on the session's connection, in the
 * caller's transaction. A writer of the same key waits until that transaction ends.
 */
@QuarkusTest
public class ReactiveLockedWriteTest {

    static final Duration BLOCKED = Duration.ofMillis(700);

    @BeforeEach
    void clear() {
        given().when().delete("/locked").then().statusCode(204);
    }

    @Test
    void aWriterOfTheSameKeyWaitsForTheCommit() throws Exception {
        assertWaits("locked-events");
    }

    @Test
    void theLockTableExcludesToo() throws Exception {
        assertWaits("locked-table-events");
        assertThat(Long.parseLong(given().get("/locked/lock-table-rows").then().statusCode(200).extract().asString()))
                .isEqualTo(4096L);
    }

    @Test
    void theAdvisoryLockIsUsed() throws Exception {
        CompletableFuture<Void> first = hold("locked-events", "k", "held");
        assertThat(Long.parseLong(given().get("/locked/advisory-locks").then().statusCode(200).extract().asString()))
                .isEqualTo(1L);
        given().queryParam("payload", "held").post("/locked/release").then().statusCode(204);
        first.get(10, TimeUnit.SECONDS);
    }

    @Test
    void otherKeysDoNotWait() throws Exception {
        CompletableFuture<Void> first = hold("locked-events", "k", "first");
        send("locked-events", "j", "other").get(10, TimeUnit.SECONDS);
        given().queryParam("payload", "first").post("/locked/release").then().statusCode(204);
        first.get(10, TimeUnit.SECONDS);
    }

    private void assertWaits(String channel) throws Exception {
        CompletableFuture<Void> first = hold(channel, "k", channel + "-first");
        CompletableFuture<Void> second = send(channel, "k", channel + "-second");

        await().pollDelay(BLOCKED).atMost(BLOCKED.plusSeconds(1)).until(() -> true);
        assertThat(second).as("the second writer is blocked").isNotDone();

        given().queryParam("payload", channel + "-first").post("/locked/release").then().statusCode(204);
        first.get(10, TimeUnit.SECONDS);
        second.get(10, TimeUnit.SECONDS);

        assertThat(payloads(channel)).containsExactly(channel + "-first", channel + "-second");
    }

    private static CompletableFuture<Void> hold(String channel, String key, String payload) {
        CompletableFuture<Void> held = CompletableFuture.runAsync(() -> given()
                .queryParam("channel", channel).queryParam("key", key).queryParam("payload", payload)
                .post("/locked/hold").then().statusCode(204));
        await().atMost(Duration.ofSeconds(10)).until(() -> given().queryParam("payload", payload)
                .get("/locked/sent").then().statusCode(200).extract().asString().equals("true"));
        return held;
    }

    private static CompletableFuture<Void> send(String channel, String key, String payload) {
        return CompletableFuture.runAsync(() -> given()
                .queryParam("channel", channel).queryParam("key", key).queryParam("payload", payload)
                .post("/locked/send").then().statusCode(204));
    }

    private static List<String> payloads(String channel) {
        return given().queryParam("channel", channel).get("/locked/payloads")
                .then().statusCode(200).extract().jsonPath().getList(".", String.class);
    }
}
