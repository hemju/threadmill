package com.hemju.threadmill.core.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class JobStoreCapabilitiesTest {

  private static final long KIB = 1024L;
  private static final long MIB = 1024L * KIB;

  @Test
  void theDefaultMaximumDerivesExactlyTheDefaults() {
    var defaults = JobStoreCapabilities.defaults();

    assertThat(
            defaults.withMaxSerializedJobBytes(JobStoreCapabilities.DEFAULT_MAX_SERIALIZED_BYTES))
        .isEqualTo(defaults);
    assertThat(defaults.maxInitialJobBytes()).isEqualTo(240 * KIB);
  }

  @Test
  void aLargerMaximumKeepsEveryBudgetAtItsCeilingAndOnlyGrowsThePayloadRoom() {
    var caps = JobStoreCapabilities.defaults().withMaxSerializedJobBytes(MIB);

    assertThat(caps.maxSerializedJobBytes()).isEqualTo(MIB);
    assertThat(caps.maxJobLogBytes()).isEqualTo(64 * KIB);
    assertThat(caps.maxMetadataBytes()).isEqualTo(64 * KIB);
    assertThat(caps.maxFailureMetadataBytes()).isEqualTo(32 * KIB);
    assertThat(caps.maxInitialJobBytes()).isEqualTo(MIB - 16 * KIB);
  }

  @Test
  void aSmallerMaximumScalesTheBudgetsByTheirDocumentedShares() {
    var caps = JobStoreCapabilities.defaults().withMaxSerializedJobBytes(96 * KIB);

    assertThat(caps.maxJobLogBytes()).isEqualTo(24 * KIB);
    assertThat(caps.maxMetadataBytes()).isEqualTo(24 * KIB);
    assertThat(caps.maxFailureMetadataBytes()).isEqualTo(12 * KIB);
    assertThat(caps.maxInitialJobBytes()).isEqualTo(80 * KIB);
  }

  @Test
  void theSmallestAcceptedMaximumKeepsTheFullLifecycleReserve() {
    var caps = JobStoreCapabilities.defaults()
        .withMaxSerializedJobBytes(JobStoreCapabilities.MIN_CONFIGURABLE_MAX_SERIALIZED_BYTES);

    assertThat(JobStoreCapabilities.MIN_CONFIGURABLE_MAX_SERIALIZED_BYTES).isEqualTo(64 * KIB);
    assertThat(caps.maxSerializedJobBytes() - caps.maxInitialJobBytes()).isEqualTo(16 * KIB);
  }

  @Test
  void theLargestAcceptedMaximumIsTheAtomicBulkInsertBudget() {
    var defaults = JobStoreCapabilities.defaults();

    var caps = defaults.withMaxSerializedJobBytes(defaults.maxBulkInsertBytes());

    assertThat(caps.maxSerializedJobBytes()).isEqualTo(8 * MIB);
    assertThat(caps.maxInitialJobBytes()).isEqualTo(8 * MIB - 16 * KIB);
  }

  @Test
  void derivationKeepsTheStoresFeatureDeclarationAndCountBudgets() {
    var keyValueStore =
        new JobStoreCapabilities(512 * KIB, 1, 2, 7, false, false, false, false, 3, 42);

    var caps = keyValueStore.withMaxSerializedJobBytes(2 * MIB);

    assertThat(caps)
        .isEqualTo(new JobStoreCapabilities(
            2 * MIB, 64 * 1024, 32 * 1024, 7, false, false, false, false, 64 * 1024, 42));
  }

  @ParameterizedTest
  @ValueSource(longs = {Long.MIN_VALUE, -1, 0, 1, 64 * KIB - 1, 8 * MIB + 1, Long.MAX_VALUE})
  void aMaximumOutsideTheSupportedRangeIsRejected(long maxBytes) {
    assertThatThrownBy(() -> JobStoreCapabilities.defaults().withMaxSerializedJobBytes(maxBytes))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("between 65536 bytes (64 KiB) and 8388608 bytes")
        .hasMessageEndingWith("was " + maxBytes);
  }
}
