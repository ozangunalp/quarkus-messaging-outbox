package io.quarkiverse.messaging.outbox.jdbc.deployment;

import java.util.List;

import jakarta.inject.Singleton;

import io.quarkiverse.messaging.outbox.deployment.OutboxTableNameBuildItem;
import io.quarkiverse.messaging.outbox.jdbc.JdbcDefaultOutboxStoreFactory;
import io.quarkiverse.messaging.outbox.jdbc.JdbcOutboxRecorder;
import io.quarkiverse.messaging.outbox.jdbc.JdbcOutboxStoreFactory;
import io.quarkiverse.messaging.outbox.jdbc.JdbcOutboxTables;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.arc.deployment.SyntheticBeanBuildItem;
import io.quarkus.bootstrap.classloading.QuarkusClassLoader;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.ExecutionTime;
import io.quarkus.deployment.annotations.Record;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageResourceBuildItem;

class JdbcOutboxProcessor {

    /** The factories of the Hibernate stores, which are the default store when installed. */
    static final List<String> HIBERNATE_STORE_FACTORIES = List.of(
            "io.quarkiverse.messaging.outbox.hibernate.orm.HibernateOrmOutboxStoreFactory",
            "io.quarkiverse.messaging.outbox.hibernate.reactive.HibernateReactiveOutboxStoreFactory");

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem("messaging-outbox-jdbc");
    }

    @BuildStep
    AdditionalBeanBuildItem registerBeans() {
        AdditionalBeanBuildItem.Builder builder = AdditionalBeanBuildItem.builder()
                .addBeanClasses(JdbcOutboxStoreFactory.class)
                .setUnremovable();
        if (HIBERNATE_STORE_FACTORIES.stream().noneMatch(QuarkusClassLoader::isClassPresentAtRuntime)) {
            builder.addBeanClasses(JdbcDefaultOutboxStoreFactory.class);
        }
        return builder.build();
    }

    @BuildStep
    @Record(ExecutionTime.STATIC_INIT)
    SyntheticBeanBuildItem tables(OutboxTableNameBuildItem tableNames, JdbcOutboxRecorder recorder) {
        return SyntheticBeanBuildItem.configure(JdbcOutboxTables.class)
                .scope(Singleton.class)
                .unremovable()
                .supplier(recorder.tables(tableNames.getTableName(), tableNames.getLeaseTableName()))
                .done();
    }

    @BuildStep
    NativeImageResourceBuildItem ddl() {
        return new NativeImageResourceBuildItem(
                "META-INF/quarkus-messaging-outbox/jdbc/postgresql.sql",
                "META-INF/quarkus-messaging-outbox/jdbc/mysql.sql");
    }
}
