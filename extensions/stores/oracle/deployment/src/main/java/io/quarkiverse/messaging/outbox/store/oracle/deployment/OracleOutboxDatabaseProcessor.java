package io.quarkiverse.messaging.outbox.store.oracle.deployment;

import io.quarkiverse.messaging.outbox.store.oracle.OracleOutboxDatabase;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;

class OracleOutboxDatabaseProcessor {

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem("messaging-outbox-store-oracle");
    }

    @BuildStep
    AdditionalBeanBuildItem registerBeans() {
        return AdditionalBeanBuildItem.unremovableOf(OracleOutboxDatabase.class);
    }
}
