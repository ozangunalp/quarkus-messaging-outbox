package io.quarkiverse.messaging.outbox.store.mysql.deployment;

import io.quarkiverse.messaging.outbox.store.mysql.MysqlOutboxDatabase;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;

class MysqlOutboxDatabaseProcessor {

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem("messaging-outbox-store-mysql");
    }

    @BuildStep
    AdditionalBeanBuildItem registerBeans() {
        return AdditionalBeanBuildItem.unremovableOf(MysqlOutboxDatabase.class);
    }
}
