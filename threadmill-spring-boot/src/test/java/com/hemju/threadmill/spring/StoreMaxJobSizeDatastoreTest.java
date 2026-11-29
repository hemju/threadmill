package com.hemju.threadmill.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import javax.sql.DataSource;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import com.hemju.threadmill.core.Job;
import com.hemju.threadmill.core.OversizedJobException;
import com.hemju.threadmill.core.spec.JobArgument;
import com.hemju.threadmill.core.spec.JobSpec;
import com.hemju.threadmill.core.store.JobStore;
import com.hemju.threadmill.core.store.JobStoreCapabilities;
import com.hemju.threadmill.store.oracle.OracleJobStore;
import com.hemju.threadmill.store.oracle.OracleMigrationRunner;
import com.hemju.threadmill.store.postgres.PostgresJobStore;
import com.hemju.threadmill.store.redis.RedisJobStore;

/**
 * {@code threadmill.store.max-job-size} reaches every durable store the
 * starter creates, in every enqueue mode that builds a different store, and the
 * real store enforces it: a job larger than the default fits under a raised
 * maximum, and one above the configured initial budget is rejected.
 */
@EnabledIf("com.hemju.threadmill.spring.DockerAvailable#check")
class StoreMaxJobSizeDatastoreTest {

  private static final long MAX_JOB_BYTES = 1024L * 1024L;
  private static final JobStoreCapabilities RAISED =
      JobStoreCapabilities.defaults().withMaxSerializedJobBytes(MAX_JOB_BYTES);

  @SuppressWarnings("resource")
  private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(
          DockerImageName.parse("postgres:18-alpine"))
      .withDatabaseName("threadmill")
      .withUsername("threadmill")
      .withPassword("threadmill");

  @SuppressWarnings("resource")
  private static final GenericContainer<?> REDIS = new GenericContainer<>(
          DockerImageName.parse("redis:7.4-alpine"))
      .withExposedPorts(6379)
      .withCommand("redis-server", "--appendonly", "yes", "--maxmemory-policy", "noeviction")
      .waitingFor(Wait.forSuccessfulCommand("redis-cli ping"));

  private static DataSource postgres;

  @BeforeAll
  static void start() {
    POSTGRES.start();
    REDIS.start();
    var ds = new PGSimpleDataSource();
    ds.setUrl(POSTGRES.getJdbcUrl());
    ds.setUser(POSTGRES.getUsername());
    ds.setPassword(POSTGRES.getPassword());
    postgres = ds;
  }

  @AfterAll
  static void stop() {
    if (POSTGRES.isRunning()) POSTGRES.stop();
    if (REDIS.isRunning()) REDIS.stop();
  }

  private static ApplicationContextRunner runner() {
    return new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(
            ThreadmillRedisAutoConfiguration.class,
            ThreadmillPostgresAutoConfiguration.class,
            ThreadmillOracleAutoConfiguration.class,
            ThreadmillAutoConfiguration.class))
        .withPropertyValues(
            "threadmill.enabled=false",
            "threadmill.remote-wake.enabled=false",
            "threadmill.store.max-job-size=1MB");
  }

  // join_transaction builds the JDBC stores with another constructor and
  // transaction boundary; after_commit and immediate share one construction.
  @ParameterizedTest
  @EnumSource(
      value = SpringEnqueueMode.class,
      names = {"AFTER_COMMIT", "JOIN_TRANSACTION"})
  void thePostgresStoreReceivesAndEnforcesTheConfiguredMaximum(SpringEnqueueMode mode) {
    runner()
        .withBean(DataSource.class, () -> postgres)
        .withPropertyValues("threadmill.spring.enqueue-mode=" + mode.name())
        .run(context -> {
          assertThat(context).hasNotFailed();
          var store = context.getBean(JobStore.class);
          assertThat(store).isInstanceOf(PostgresJobStore.class);
          assertThat(store.supportsExternalTransactions())
              .isEqualTo(mode == SpringEnqueueMode.JOIN_TRANSACTION);
          assertThat(store.capabilities()).isEqualTo(RAISED);
          assertEnforced(store);
        });
  }

  @ParameterizedTest
  @EnumSource(
      value = SpringEnqueueMode.class,
      names = {"AFTER_COMMIT", "JOIN_TRANSACTION"})
  void theOracleStoreReceivesAndEnforcesTheConfiguredMaximum(SpringEnqueueMode mode) {
    // The Oracle database is shared by the test JVM; start from no schema like
    // the other Oracle wiring tests, so the default migrate mode installs it.
    new OracleMigrationRunner(OracleTestDatabase.dataSource()).dropThreadmillObjects();
    runner()
        .withBean(DataSource.class, () -> new DelegatingDataSource(OracleTestDatabase.dataSource()))
        .withPropertyValues(
            "threadmill.store.jdbc-type=oracle", "threadmill.spring.enqueue-mode=" + mode.name())
        .run(context -> {
          assertThat(context).hasNotFailed();
          var store = context.getBean(JobStore.class);
          assertThat(store).isInstanceOf(OracleJobStore.class);
          assertThat(store.supportsExternalTransactions())
              .isEqualTo(mode == SpringEnqueueMode.JOIN_TRANSACTION);
          assertThat(store.capabilities()).isEqualTo(RAISED);
          assertEnforced(store);
        });
  }

  @Test
  void theRedisStoreReceivesTheConfiguredMaximumAndKeepsItsFeatureDeclaration() {
    runner()
        .withPropertyValues(
            "threadmill.store.redis.uri=redis://" + REDIS.getHost() + ":"
                + REDIS.getMappedPort(6379),
            "threadmill.store.redis.reset-on-start=true",
            "threadmill.store.redis.allow-destructive-reset=true")
        .run(context -> {
          assertThat(context).hasNotFailed();
          var store = context.getBean(JobStore.class);
          assertThat(store).isInstanceOf(RedisJobStore.class);
          assertThat(store.capabilities())
              .isEqualTo(
                  RedisJobStore.defaultCapabilities().withMaxSerializedJobBytes(MAX_JOB_BYTES));
          assertThat(store.capabilities().supportsRichSearch()).isFalse();
          assertEnforced(store);
        });
  }

  /** A job too large for the default fits; one above the configured initial budget does not. */
  private static void assertEnforced(JobStore store) {
    var beyondTheDefault = jobWithPayload(512 * 1024);
    store.insert(beyondTheDefault);
    var loaded = store.findById(beyondTheDefault.id()).orElseThrow();
    assertThat(loaded.spec()).isEqualTo(beyondTheDefault.spec());

    var beyondTheConfigured = jobWithPayload((int) RAISED.maxInitialJobBytes());
    assertThatThrownBy(() -> store.insert(beyondTheConfigured))
        .isInstanceOf(OversizedJobException.class);
    assertThat(beyondTheConfigured.version()).isZero();
    assertThat(store.findById(beyondTheConfigured.id())).isEmpty();
  }

  private static Job jobWithPayload(int length) {
    return Job.builder()
        .spec(JobSpec.of("example.Handler", new JobArgument("example.Payload", "x".repeat(length))))
        .build();
  }
}
