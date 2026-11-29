package com.hemju.threadmill.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;

import javax.sql.DataSource;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.AbstractDataSource;

import com.hemju.threadmill.core.Job;
import com.hemju.threadmill.core.OversizedJobException;
import com.hemju.threadmill.core.spec.JobArgument;
import com.hemju.threadmill.core.spec.JobSpec;
import com.hemju.threadmill.core.store.JobStore;
import com.hemju.threadmill.core.store.JobStoreCapabilities;
import com.hemju.threadmill.store.memory.InMemoryJobStore;

/**
 * {@code threadmill.store.max-job-size} without a datastore: the in-memory
 * store receives the derived capabilities, the default changes nothing, and an
 * invalid value fails startup before any store auto-configuration contacts its
 * datastore. {@link StoreMaxJobSizeDatastoreTest} covers the durable stores.
 */
class StoreMaxJobSizeAutoConfigurationTest {

  private static final long KIB = 1024L;
  private static final long MIB = 1024L * KIB;

  private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(
          ThreadmillRedisAutoConfiguration.class,
          ThreadmillPostgresAutoConfiguration.class,
          ThreadmillOracleAutoConfiguration.class,
          ThreadmillAutoConfiguration.class))
      .withPropertyValues("threadmill.enabled=false");

  private final ApplicationContextRunner memoryRunner =
      contextRunner.withPropertyValues("threadmill.store.memory.enabled=true");

  @Test
  void anUnsetMaxJobSizeKeepsTheDefaultCapabilities() {
    assertThat(new ThreadmillProperties().getStore().getMaxJobSize().toBytes())
        .isEqualTo(JobStoreCapabilities.DEFAULT_MAX_SERIALIZED_BYTES);
    memoryRunner.run(context -> {
      assertThat(context).hasNotFailed();
      assertThat(context.getBean(JobStore.class).capabilities())
          .isEqualTo(JobStoreCapabilities.defaults());
    });
  }

  @Test
  void theMaxJobSizeReachesTheInMemoryStoreWithItsDerivedBudgets() {
    memoryRunner.withPropertyValues("threadmill.store.max-job-size=1MB").run(context -> {
      assertThat(context).hasNotFailed();
      var store = context.getBean(JobStore.class);
      assertThat(store).isInstanceOf(InMemoryJobStore.class);
      var caps = store.capabilities();
      assertThat(caps.maxSerializedJobBytes()).isEqualTo(MIB);
      assertThat(caps.maxInitialJobBytes()).isEqualTo(MIB - 16 * KIB);
      assertThat(caps.maxJobLogBytes()).isEqualTo(64 * KIB);
      assertThat(caps.maxMetadataBytes()).isEqualTo(64 * KIB);
      assertThat(caps.maxFailureMetadataBytes()).isEqualTo(32 * KIB);
      assertThat(caps).isEqualTo(JobStoreCapabilities.defaults().withMaxSerializedJobBytes(MIB));

      var beyondTheDefault = jobWithPayload((int) (512 * KIB));
      store.insert(beyondTheDefault);
      assertThat(store.findById(beyondTheDefault.id())).isPresent();
      var beyondTheConfigured = jobWithPayload((int) caps.maxInitialJobBytes());
      assertThatThrownBy(() -> store.insert(beyondTheConfigured))
          .isInstanceOf(OversizedJobException.class);
    });
  }

  @Test
  void aSmallerMaxJobSizeScalesTheBudgets() {
    memoryRunner.withPropertyValues("threadmill.store.max-job-size=128KB").run(context -> {
      assertThat(context).hasNotFailed();
      var caps = context.getBean(JobStore.class).capabilities();
      assertThat(caps.maxSerializedJobBytes()).isEqualTo(128 * KIB);
      assertThat(caps.maxInitialJobBytes()).isEqualTo(112 * KIB);
      assertThat(caps.maxJobLogBytes()).isEqualTo(32 * KIB);
      assertThat(caps.maxMetadataBytes()).isEqualTo(32 * KIB);
      assertThat(caps.maxFailureMetadataBytes()).isEqualTo(16 * KIB);
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {"9MB", "8388609B", "63KB", "0", "-1KB"})
  void aMaxJobSizeOutsideTheSupportedRangeFailsStartup(String value) {
    memoryRunner.withPropertyValues("threadmill.store.max-job-size=" + value).run(context -> {
      assertThat(context).hasFailed();
      assertThat(context.getStartupFailure())
          .hasStackTraceContaining("Invalid threadmill.store.max-job-size=")
          .hasStackTraceContaining("8388608 bytes (8 MiB, the atomic bulk-insert budget)");
    });
  }

  @Test
  void aNullMaxJobSizeIsRejectedByName() {
    // The binder never sets null from configuration (an empty value keeps the
    // default); a programmatic setMaxJobSize(null) still fails clearly.
    var properties = new ThreadmillProperties();
    properties.getStore().setMaxJobSize(null);

    assertThatThrownBy(() ->
            ThreadmillStoreCapabilities.configured(JobStoreCapabilities.defaults(), properties))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("threadmill.store.max-job-size must not be empty");
  }

  @Test
  void anInvalidMaxJobSizeFailsBeforeThePostgresStoreTouchesItsDataSource() {
    var connections = new AtomicInteger();
    contextRunner
        .withBean(DataSource.class, () -> refusingDataSource(connections))
        .withPropertyValues(
            "threadmill.store.max-job-size=16MB",
            "threadmill.store.postgres.schema-mode=drop-and-migrate",
            "threadmill.store.postgres.allow-destructive-schema-reset=true")
        .run(context -> {
          assertThat(context).hasFailed();
          assertThat(context.getStartupFailure())
              .hasStackTraceContaining("Invalid threadmill.store.max-job-size=");
          assertThat(connections).hasValue(0);
        });
  }

  @Test
  void anInvalidMaxJobSizeFailsBeforeTheOracleStoreTouchesItsDataSource() {
    var connections = new AtomicInteger();
    contextRunner
        .withBean(DataSource.class, () -> refusingDataSource(connections))
        .withPropertyValues(
            "threadmill.store.jdbc-type=oracle",
            "threadmill.store.max-job-size=16MB",
            "threadmill.store.oracle.schema-mode=drop-and-migrate",
            "threadmill.store.oracle.allow-destructive-schema-reset=true")
        .run(context -> {
          assertThat(context).hasFailed();
          assertThat(context.getStartupFailure())
              .hasStackTraceContaining("Invalid threadmill.store.max-job-size=");
          assertThat(connections).hasValue(0);
        });
  }

  @Test
  void anInvalidMaxJobSizeFailsBeforeTheRedisStoreConnects() {
    // Nothing listens on port 1: a store that connected first would fail
    // with a connection error instead of naming the property.
    contextRunner
        .withPropertyValues(
            "threadmill.store.redis.uri=redis://127.0.0.1:1",
            "threadmill.store.redis.reset-on-start=true",
            "threadmill.store.redis.allow-destructive-reset=true",
            "threadmill.store.max-job-size=16MB")
        .run(context -> {
          assertThat(context).hasFailed();
          assertThat(context.getStartupFailure())
              .hasStackTraceContaining("Invalid threadmill.store.max-job-size=")
              .rootCause()
              .isInstanceOf(IllegalArgumentException.class)
              .hasMessageStartingWith("maxSerializedJobBytes must be between");
        });
  }

  private static Job jobWithPayload(int length) {
    return Job.builder()
        .spec(JobSpec.of("example.Handler", new JobArgument("example.Payload", "x".repeat(length))))
        .build();
  }

  private static DataSource refusingDataSource(AtomicInteger connections) {
    return new AbstractDataSource() {
      @Override
      public Connection getConnection() throws SQLException {
        connections.incrementAndGet();
        throw new SQLException("the size check must run before any connection");
      }

      @Override
      public Connection getConnection(String username, String password) throws SQLException {
        return getConnection();
      }
    };
  }
}
