package com.hemju.threadmill.core.store;

/**
 * Capability descriptor for a {@link JobStore} implementation.
 *
 * <p>The {@code JobStore} SPI is expressed in operations and guarantees, not
 * in SQL — but storage backends differ in what they can do cheaply (a
 * key-value store has limited search; a relational store does not). The
 * capabilities descriptor lets a backend declare those differences
 * <em>at runtime</em>, so engine logic can adapt without lying to the
 * contract test suite.
 *
 * <h2>Size budgets</h2>
 * <p>The serializer enforces every size limit against the capabilities of the
 * store it writes to. One maximum, {@link #maxSerializedJobBytes()}, governs a
 * job's whole stored body; the log, metadata and failure-detail budgets are
 * soft limits inside it, and {@link #maxInitialJobBytes()} keeps part of it
 * back for the data a job gains over its life. {@link #defaults()} uses a
 * 256 KiB maximum; {@link #withMaxSerializedJobBytes(long)} chooses another one
 * and derives the other budgets from it:
 *
 * <table>
 *   <caption>Budgets derived from the maximum</caption>
 *   <tr><th>Budget</th><th>Share of the maximum</th><th>Ceiling</th></tr>
 *   <tr><td>{@link #maxJobLogBytes()}</td><td>a quarter</td><td>64 KiB</td></tr>
 *   <tr><td>{@link #maxMetadataBytes()}</td><td>a quarter</td><td>64 KiB</td></tr>
 *   <tr><td>{@link #maxFailureMetadataBytes()}</td><td>an eighth</td><td>32 KiB</td></tr>
 *   <tr><td>lifecycle reserve ({@link #maxSerializedJobBytes()} minus
 *       {@link #maxInitialJobBytes()})</td><td>a quarter</td><td>16 KiB</td></tr>
 * </table>
 *
 * <p>At 256 KiB and above every budget is at its ceiling, so a larger maximum
 * only adds room for the payload.
 *
 * @param maxSerializedJobBytes  hard upper bound on the serialized size of
 *                               a single job; saves above this are rejected
 *                               cleanly (never corrupt the version)
 * @param maxJobLogBytes         soft upper bound on the serialized
 *                               {@code JobLog} portion of a job. At
 *                               serialization time the oldest log entries
 *                               are trimmed FIFO until the log fits this
 *                               budget. {@link #withMaxSerializedJobBytes(long)}
 *                               derives it as a quarter of
 *                               {@code maxSerializedJobBytes}, capped at 64 KiB.
 * @param maxFailureMetadataBytes soft upper bound on the {@code message}
 *                               field of FAILED / QUARANTINED state-history
 *                               entries. Exception messages above this are
 *                               truncated with a sentinel suffix at
 *                               serialization time.
 *                               {@link #withMaxSerializedJobBytes(long)} derives
 *                               it as an eighth of {@code maxSerializedJobBytes},
 *                               capped at 32 KiB.
 * @param maxClaimBatch          maximum number of jobs that can be claimed
 *                               in one call (a backend may further reduce
 *                               this internally)
 * @param supportsRichSearch     whether the store supports queue/handler filters
 *                               before pagination; key-value stores typically
 *                               return {@code false}
 * @param supportsExactCounts    whether per-state counts are point-in-time
 *                               exact; {@code false} indicates approximate
 *                               counts (still useful for dashboards)
 * @param supportsConcurrencyGroups whether claim-time per-key concurrency
 *                                  groups are enforced by this store
 * @param ordersByCreationTime   whether iteration / listing is naturally
 *                               ordered by job id (creation time, since ids
 *                               are time-ordered)
 * @param maxMetadataBytes       soft upper bound on the serialized
 *                               {@code JobMetadata} portion of a job. At
 *                               serialization time the largest user entries
 *                               are dropped first ({@code threadmill.}-prefixed
 *                               engine entries are always preserved) until the
 *                               metadata fits this budget; an elision marker
 *                               entry records the omission.
 *                               {@link #withMaxSerializedJobBytes(long)} derives
 *                               it as a quarter of {@code maxSerializedJobBytes},
 *                               capped at 64 KiB.
 * @param maxStateHistoryEntries soft upper bound on the number of retained
 *                               state-history entries. At serialization time
 *                               the creation entry and the most recent entries
 *                               are kept and the middle is elided; an elision
 *                               marker metadata entry records the omission.
 */
public record JobStoreCapabilities(
    long maxSerializedJobBytes,
    int maxJobLogBytes,
    int maxFailureMetadataBytes,
    int maxClaimBatch,
    boolean supportsRichSearch,
    boolean supportsExactCounts,
    boolean supportsConcurrencyGroups,
    boolean ordersByCreationTime,
    int maxMetadataBytes,
    int maxStateHistoryEntries) {

  /** The most {@link #maxInitialJobBytes()} keeps back for lifecycle data (16 KiB). */
  private static final long MAX_LIFECYCLE_RESERVE_BYTES = 16L * 1024L;

  /** A reasonable default of 256 KiB per serialized job. */
  public static final long DEFAULT_MAX_SERIALIZED_BYTES = 256L * 1024L;

  /**
   * The smallest maximum {@link #withMaxSerializedJobBytes(long)} accepts:
   * 64 KiB, the smallest maximum whose lifecycle reserve is the full 16 KiB.
   */
  public static final long MIN_CONFIGURABLE_MAX_SERIALIZED_BYTES = 4 * MAX_LIFECYCLE_RESERVE_BYTES;

  /** Default per-job log budget. */
  public static final int DEFAULT_MAX_JOB_LOG_BYTES = 64 * 1024;

  /** Default failure-metadata budget. */
  public static final int DEFAULT_MAX_FAILURE_METADATA_BYTES = 32 * 1024;

  /** Default metadata budget. */
  public static final int DEFAULT_MAX_METADATA_BYTES = 64 * 1024;

  /** Default state-history entry budget (a retry adds ~3 entries). */
  public static final int DEFAULT_MAX_STATE_HISTORY_ENTRIES = 200;

  /**
   * Initial job budget, reserving up to 16 KiB (one quarter for smaller caps)
   * for claim ownership, retry decisions, and bounded lifecycle history.
   */
  public long maxInitialJobBytes() {
    return maxSerializedJobBytes - Math.min(MAX_LIFECYCLE_RESERVE_BYTES, maxSerializedJobBytes / 4);
  }

  /** Maximum number of jobs in one atomic bulk insert. */
  public int maxBulkInsertJobs() {
    return 1000;
  }

  /** Maximum combined encoded job-body bytes in one atomic bulk insert (8 MiB). */
  public long maxBulkInsertBytes() {
    return 8L * 1024 * 1024;
  }

  /**
   * Returns these capabilities with another maximum serialized job size and the
   * size budgets derived from it, as the class documentation tabulates. The
   * claim batch, the state-history entry budget and every feature flag are
   * kept, so a store's own declaration of what it supports survives.
   * {@code defaults().withMaxSerializedJobBytes(DEFAULT_MAX_SERIALIZED_BYTES)}
   * equals {@link #defaults()}.
   *
   * <p>Every state transition rewrites a job's whole stored body, so a larger
   * maximum costs write volume and storage for jobs that use the room. Every
   * node and producer sharing a store must use the same maximum: a store with
   * a smaller one cannot save a job that a larger one admitted, and quarantines
   * it when it claims it.
   *
   * @param maxSerializedJobBytes the new maximum serialized size of one job
   * @return capabilities with the new maximum and the budgets derived from it
   * @throws IllegalArgumentException if the maximum is below
   *     {@link #MIN_CONFIGURABLE_MAX_SERIALIZED_BYTES}, where the lifecycle
   *     reserve would shrink below 16 KiB, or above
   *     {@link #maxBulkInsertBytes()}, because such a job could never be
   *     inserted atomically through {@link JobStore#insertAll}
   */
  public JobStoreCapabilities withMaxSerializedJobBytes(long maxSerializedJobBytes) {
    if (maxSerializedJobBytes < MIN_CONFIGURABLE_MAX_SERIALIZED_BYTES
        || maxSerializedJobBytes > maxBulkInsertBytes()) {
      throw new IllegalArgumentException("maxSerializedJobBytes must be between "
          + MIN_CONFIGURABLE_MAX_SERIALIZED_BYTES
          + " bytes (64 KiB) and "
          + maxBulkInsertBytes()
          + " bytes (8 MiB, the atomic bulk-insert budget), was "
          + maxSerializedJobBytes);
    }
    return new JobStoreCapabilities(
        maxSerializedJobBytes,
        share(maxSerializedJobBytes / 4, DEFAULT_MAX_JOB_LOG_BYTES),
        share(maxSerializedJobBytes / 8, DEFAULT_MAX_FAILURE_METADATA_BYTES),
        maxClaimBatch,
        supportsRichSearch,
        supportsExactCounts,
        supportsConcurrencyGroups,
        ordersByCreationTime,
        share(maxSerializedJobBytes / 4, DEFAULT_MAX_METADATA_BYTES),
        maxStateHistoryEntries);
  }

  private static int share(long fraction, int ceiling) {
    return (int) Math.min(fraction, ceiling);
  }

  /** Sensible defaults for an in-memory or fully-featured relational store. */
  public static JobStoreCapabilities defaults() {
    return new JobStoreCapabilities(
        DEFAULT_MAX_SERIALIZED_BYTES,
        DEFAULT_MAX_JOB_LOG_BYTES,
        DEFAULT_MAX_FAILURE_METADATA_BYTES,
        1000,
        true,
        true,
        true,
        true,
        DEFAULT_MAX_METADATA_BYTES,
        DEFAULT_MAX_STATE_HISTORY_ENTRIES);
  }
}
