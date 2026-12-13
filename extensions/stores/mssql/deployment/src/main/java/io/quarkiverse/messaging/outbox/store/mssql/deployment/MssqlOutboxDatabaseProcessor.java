package io.quarkiverse.messaging.outbox.store.mssql.deployment;

import io.quarkiverse.messaging.outbox.store.mssql.MssqlOutboxDatabase;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;

class MssqlOutboxDatabaseProcessor {

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem("messaging-outbox-store-mssql");
    }

    @BuildStep
    AdditionalBeanBuildItem registerBeans() {
        return AdditionalBeanBuildItem.unremovableOf(MssqlOutboxDatabase.class);
    }
}
