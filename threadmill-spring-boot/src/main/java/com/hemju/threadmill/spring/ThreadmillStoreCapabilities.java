package com.hemju.threadmill.spring;

import org.springframework.util.unit.DataSize;

import com.hemju.threadmill.core.store.JobStoreCapabilities;

/**
 * Applies {@code threadmill.store.max-job-size} to the capabilities of a store
 * the starter creates. Each store auto-configuration resolves its capabilities
 * first, before schema handling, connecting, or a destructive reset, so an
 * invalid value fails startup without touching the datastore.
 */
final class ThreadmillStoreCapabilities {

  static final String MAX_JOB_SIZE_PROPERTY = "threadmill.store.max-job-size";

  private ThreadmillStoreCapabilities() {}

  /**
   * Returns {@code storeDefaults} with the configured maximum job size and the
   * budgets derived from it; the store's feature flags are kept.
   *
   * @throws IllegalArgumentException naming the property when the value is
   *     empty or outside the range {@link JobStoreCapabilities} accepts
   */
  static JobStoreCapabilities configured(
      JobStoreCapabilities storeDefaults, ThreadmillProperties properties) {
    DataSize maxJobSize = properties.getStore().getMaxJobSize();
    if (maxJobSize == null) {
      throw new IllegalArgumentException(MAX_JOB_SIZE_PROPERTY + " must not be empty");
    }
    try {
      return storeDefaults.withMaxSerializedJobBytes(maxJobSize.toBytes());
    } catch (IllegalArgumentException outOfRange) {
      throw new IllegalArgumentException(
          "Invalid " + MAX_JOB_SIZE_PROPERTY + "=" + maxJobSize + ": " + outOfRange.getMessage(),
          outOfRange);
    }
  }
}
