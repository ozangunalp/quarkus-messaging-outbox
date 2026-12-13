package io.quarkiverse.messaging.outbox.store.postgresql.deployment;

import io.quarkiverse.messaging.outbox.store.postgresql.PostgresqlOutboxDatabase;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;

class PostgresqlOutboxDatabaseProcessor {

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem("messaging-outbox-store-postgresql");
    }

    @BuildStep
    AdditionalBeanBuildItem registerBeans() {
        return AdditionalBeanBuildItem.unremovableOf(PostgresqlOutboxDatabase.class);
    }
}
