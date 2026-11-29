package io.quarkiverse.messaging.outbox.it;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;

@QuarkusTest
@QuarkusTestResource(AmqpToxiproxyResource.class)
public class OutboxOptimisticTest {

    @BeforeEach
    void clearState() {
        given().when().post("/optimistic-outbox/received/clear").then().statusCode(204);
        AmqpToxiproxyResource.amqpProxy.setConnectionCut(false);
    }

    @Test
    void f10_optimisticHappyPath_directDelivery() {
        given().queryParam("msg", "direct-msg")
                .when().post("/optimistic-outbox/send")
                .then().statusCode(204);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            long count = Long.parseLong(given().when().get("/optimistic-outbox/received/count")
                    .then().statusCode(200).extract().body().asString());
            assertThat(count).isGreaterThanOrEqualTo(1);
        });
    }

    @Test
    void f10_optimisticBrokerDown_storedAndDeliveredAfterRecovery() {
        AmqpToxiproxyResource.amqpProxy.setConnectionCut(true);

        given().queryParam("msg", "stored-msg")
                .when().post("/optimistic-outbox/send")
                .then().statusCode(204);

        AmqpToxiproxyResource.amqpProxy.setConnectionCut(false);

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            long count = Long.parseLong(given().when().get("/optimistic-outbox/received/count")
                    .then().statusCode(200).extract().body().asString());
            assertThat(count).isGreaterThanOrEqualTo(1);
        });
    }

    @Test
    void optimistic_outboxIdReachesConsumer() {
        given().queryParam("msg", "id-msg")
                .when().post("/optimistic-outbox/send")
                .then().statusCode(204);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            long count = Long.parseLong(given().when().get("/optimistic-outbox/received/count")
                    .then().statusCode(200).extract().body().asString());
            assertThat(count).isGreaterThanOrEqualTo(1);
        });

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            String ids = given().when().get("/optimistic-outbox/received/message-ids")
                    .then().statusCode(200).extract().body().asString();
            assertThat(ids).isNotEmpty();
            UUID.fromString(ids.split(",")[0]);
        });
    }
}
