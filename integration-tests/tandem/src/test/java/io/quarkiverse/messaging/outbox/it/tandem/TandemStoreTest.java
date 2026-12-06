package io.quarkiverse.messaging.outbox.it.tandem;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.quarkus.test.junit.QuarkusTest;

/**
 * The Tandem store in an application: {@code OutboxEmitter} writes to {@code tandem_outbox}, and the rows are
 * read back directly. Tandem's relay is not running: these rows stay pending, as they would until Tandem
 * publishes them.
 */
@QuarkusTest
public class TandemStoreTest {

    @Test
    void aSendWritesOneTandemRow() {
        given().queryParam("id", "o-1").queryParam("amount", 42)
                .when().post("/orders/place")
                .then().statusCode(204);

        List<Map<String, Object>> rows = rows();
        assertThat(rows).anySatisfy(row -> {
            assertThat(row.get("aggregateId")).isEqualTo("o-1");
            assertThat(row.get("aggregateType")).isEqualTo("Order");
            assertThat(row.get("type")).isEqualTo("OrderPlaced");
            assertThat(((Number) row.get("status")).intValue()).isZero();
            String payload = (String) row.get("payload");
            assertThat(payload).contains("\"orderId\"").contains("\"o-1\"");
        });
    }

    @Test
    void aSequencedSendSetsTheSeq() {
        given().queryParam("id", "o-2").queryParam("amount", 10).queryParam("seq", 1)
                .when().post("/orders/place-sequenced")
                .then().statusCode(204);

        List<Map<String, Object>> rows = rows();
        assertThat(rows).anySatisfy(row -> {
            assertThat(row.get("aggregateId")).isEqualTo("o-2");
            assertThat(((Number) row.get("seq")).longValue()).isEqualTo(1);
        });
    }

    @Test
    void multipleSendsWriteMultipleRows() {
        long before = count();
        for (int i = 0; i < 5; i++) {
            given().queryParam("id", "m-" + i).queryParam("amount", i * 10)
                    .when().post("/orders/place")
                    .then().statusCode(204);
        }

        assertThat(count()).isEqualTo(before + 5);
    }

    private List<Map<String, Object>> rows() {
        return given().when().get("/orders/rows")
                .then().statusCode(200)
                .extract().jsonPath().getList(".");
    }

    private long count() {
        return Long.parseLong(given().when().get("/orders/count")
                .then().statusCode(200).extract().body().asString());
    }
}
