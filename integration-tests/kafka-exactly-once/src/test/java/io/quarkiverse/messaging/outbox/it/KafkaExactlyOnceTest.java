package io.quarkiverse.messaging.outbox.it;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.quarkus.test.junit.QuarkusTest;

@QuarkusTest
public class KafkaExactlyOnceTest {

    @BeforeEach
    void clearState() {
        given().when().post("/exactly-once/received/clear").then().statusCode(204);
        given().when().post("/retry-test/received/clear").then().statusCode(204);
    }

    @Test
    void f1_everyRecordArrivesOnceAndInOrder() {
        int count = 10;
        for (int i = 0; i < count; i++) {
            given().queryParam("msg", "msg-" + i)
                    .when().post("/exactly-once/send")
                    .then().statusCode(204);
        }

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            long received = Long.parseLong(given().when().get("/exactly-once/received/count")
                    .then().statusCode(200).extract().body().asString());
            assertThat(received).isEqualTo(count);
        });

        List<String> messages = given().when().get("/exactly-once/received")
                .then().statusCode(200).extract().jsonPath().getList(".", String.class);
        for (int i = 0; i < count; i++) {
            assertThat(messages.get(i)).isEqualTo("msg-" + i);
        }

        List<String> outboxIds = given().when().get("/exactly-once/received/outbox-ids")
                .then().statusCode(200).extract().jsonPath().getList(".", String.class);
        Set<String> uniqueIds = new HashSet<>(outboxIds);
        assertThat(uniqueIds).hasSize(count);
    }

    @Test
    void f2_nackAndRetryStillDeliverExactlyOnce() {
        int count = 5;
        for (int i = 0; i < count; i++) {
            given().queryParam("msg", "retry-" + i)
                    .when().post("/retry-test/send")
                    .then().statusCode(204);
        }

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            long received = Long.parseLong(given().when().get("/retry-test/received/count")
                    .then().statusCode(200).extract().body().asString());
            assertThat(received).isEqualTo(count);
        });

        List<String> messages = given().when().get("/retry-test/received")
                .then().statusCode(200).extract().jsonPath().getList(".", String.class);
        assertThat(messages).hasSize(count);
        for (int i = 0; i < count; i++) {
            assertThat(messages.get(i)).isEqualTo("retry-" + i);
        }

        List<String> outboxIds = given().when().get("/retry-test/received/outbox-ids")
                .then().statusCode(200).extract().jsonPath().getList(".", String.class);
        Set<String> uniqueIds = new HashSet<>(outboxIds);
        assertThat(uniqueIds).as("Each record has a unique outbox-id, no duplicates").hasSize(count);
    }
}
