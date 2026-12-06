package io.quarkiverse.messaging.outbox.tandem.deployment;

import io.quarkiverse.messaging.outbox.tandem.TandemOutboxWriterFactory;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;

class TandemOutboxProcessor {

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem("messaging-outbox-tandem");
    }

    @BuildStep
    AdditionalBeanBuildItem registerBeans() {
        return AdditionalBeanBuildItem.builder()
                .addBeanClasses(TandemOutboxWriterFactory.class)
                .setUnremovable()
                .build();
    }
}
