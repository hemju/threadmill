package com.hemju.threadmill.store.redis;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.LockSupport;

import io.lettuce.core.AbstractRedisClient;
import io.lettuce.core.KeyScanCursor;
import io.lettuce.core.Limit;
import io.lettuce.core.Range;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.RedisURI;
import io.lettuce.core.ScanArgs;
import io.lettuce.core.ScoredValue;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SetArgs;
import io.lettuce.core.ZAddArgs;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands;
import io.lettuce.core.cluster.api.sync.RedisClusterCommands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.hemju.threadmill.core.ConcurrencyMode;
import com.hemju.threadmill.core.EnqueueResult;
import com.hemju.threadmill.core.Job;
import com.hemju.threadmill.core.JobEngineFatalException;
import com.hemju.threadmill.core.JobId;
import com.hemju.threadmill.core.JobReplacement;
import com.hemju.threadmill.core.JobReplacements;
import com.hemju.threadmill.core.JobSnapshot;
import com.hemju.threadmill.core.JobState;
import com.hemju.threadmill.core.JobStateEntry;
import com.hemju.threadmill.core.Names;
import com.hemju.threadmill.core.NodeId;
import com.hemju.threadmill.core.OversizedJobException;
import com.hemju.threadmill.core.StaleJobException;
import com.hemju.threadmill.core.StoreCapacityExceededException;
import com.hemju.threadmill.core.engine.RemoteWakeChannel;
import com.hemju.threadmill.core.internal.ExecutionHeartbeats;
import com.hemju.threadmill.core.internal.FatalErrors;
import com.hemju.threadmill.core.internal.RetentionPosition;
import com.hemju.threadmill.core.schedule.CronExpression;
import com.hemju.threadmill.core.schedule.CronTask;
import com.hemju.threadmill.core.schedule.CronTaskScheduleState;
import com.hemju.threadmill.core.serialization.JobSerializer;
import com.hemju.threadmill.core.serialization.JsonJobSerializer;
import com.hemju.threadmill.core.serialization.SerializationException;
import com.hemju.threadmill.core.spec.JobArgument;
import com.hemju.threadmill.core.store.BulkInsertBudget;
import com.hemju.threadmill.core.store.JobSearch;
import com.hemju.threadmill.core.store.JobStore;
import com.hemju.threadmill.core.store.JobStoreCapabilities;
import com.hemju.threadmill.core.store.Mutexes;
import com.hemju.threadmill.core.store.NodeHeartbeat;
import com.hemju.threadmill.core.store.RetentionCursor;
import com.hemju.threadmill.core.store.RetentionPage;

/**
 * Redis-backed {@link JobStore}.
 *
 * <h2>Design</h2>
 * <ul>
 *   <li>Per-job state lives in a HASH; auxiliary structures (per-queue
 *       ENQUEUED ZSET, global SCHEDULED / AWAITING / PROCESSING ZSETs, per-node
 *       PROCESSING ZSET, by-handler SET, by-state-time ZSETs, per-state counts
 *       HASH) are kept in sync inside the same atomic Lua call as the state
 *       change that affected them.</li>
 *   <li>The claim path prepares the new serialized body in Java first, then
 *       commits body, scalars, counts, and indexes together in one Lua script.
 *       A crash before the script leaves the job ENQUEUED; a crash after the
 *       script leaves a complete PROCESSING record for orphan recovery.</li>
 *   <li>Node heartbeats are TTL'd strings: key existence is the heartbeat.</li>
 * </ul>
 *
 * <h2>Durability</h2>
 * <p>Threadmill on Redis is durable to the level Redis is configured for.
 * For job-store use cases, run Redis with AOF persistence enabled
 * ({@code appendonly yes}, {@code appendfsync everysec} is a reasonable
 * default). Out of the box, Redis is less durable than PostgreSQL.
 *
 * <h2>Capability differences</h2>
 * <ul>
 *   <li>Per-state counts are exact (engine-maintained).</li>
 *   <li>{@code findByHandlerSignature} is supported via a per-handler set.</li>
 *   <li>Deep ad-hoc search across arbitrary metadata is NOT supported —
 *       use the Postgres backend if you need that. This is surfaced through
 *       {@link JobStoreCapabilities#supportsRichSearch()}.</li>
 * </ul>
 */
public final class RedisJobStore implements JobStore, AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(RedisJobStore.class);

  private static final String DELETE_NODE_HEARTBEAT_IF_STALE = """
            local heartbeat = redis.call('GET', KEYS[1])
            if not heartbeat then
              return redis.call('SREM', KEYS[2], ARGV[2])
            end
            if heartbeat == ARGV[1] then
              redis.call('DEL', KEYS[1])
              return redis.call('SREM', KEYS[2], ARGV[2])
            end
            return 0
            """;

  private final AbstractRedisClient client;
  private final AutoCloseable connection;
  private final RedisClusterCommands<String, String> commands;
  private final RedisClusterAsyncCommands<String, String> asyncCommands;
  private final JobSerializer serializer;
  private final JobStoreCapabilities capabilities;
  private final boolean ownsClient;
  private final RedisStoreConfig.RedisSafetyValidation safetyValidation;

  private final String topologyDescription;
  private final Map<String, String> claimKeyScanCursors = new LinkedHashMap<>(16, 0.75f, true);
  private final Map<String, Long> claimCandidateOffsets = new LinkedHashMap<>(16, 0.75f, true);

  public RedisJobStore(RedisURI uri) {
    this(
        connectConfiguredStandalone(uri),
        new JsonJobSerializer(),
        defaultCapabilities(),
        true,
        RedisStoreConfig.RedisSafetyValidation.strict(),
        RedisConnectionConfig.describeUri(uri));
  }

  public RedisJobStore(RedisStoreConfig config) {
    this(config, new JsonJobSerializer(), defaultCapabilities());
  }

  /**
   * Creates a store that owns its client, connected from {@code config}, with
   * an explicit serializer and capabilities. Derive the capabilities from
   * {@link #defaultCapabilities()} so the store keeps declaring that it has no
   * rich search, for example
   * {@code defaultCapabilities().withMaxSerializedJobBytes(maxBytes)}.
   */
  public RedisJobStore(
      RedisStoreConfig config, JobSerializer serializer, JobStoreCapabilities capabilities) {
    // Checked before connecting: the client this constructor opens must not
    // leak behind an argument error.
    Objects.requireNonNull(serializer, "serializer");
    Objects.requireNonNull(capabilities, "capabilities");
    this(
        connect(config),
        serializer,
        capabilities,
        true,
        config.safetyValidation(),
        RedisConnectionConfig.describe(config));
  }

  /** Creates a store from a caller-managed standalone or Sentinel client. */
  public RedisJobStore(RedisClient client) {
    this(client, new JsonJobSerializer(), defaultCapabilities());
  }

  public RedisJobStore(
      RedisClient client, JobSerializer serializer, JobStoreCapabilities capabilities) {
    this(
        connectStandalone(Objects.requireNonNull(client, "client")),
        serializer,
        capabilities,
        false,
        RedisStoreConfig.RedisSafetyValidation.strict(),
        "standalone (client-injected)");
  }

  public RedisJobStore(
      RedisClient client,
      JobSerializer serializer,
      JobStoreCapabilities capabilities,
      RedisStoreConfig.RedisSafetyValidation safetyValidation) {
    this(
        connectStandalone(Objects.requireNonNull(client, "client")),
        serializer,
        capabilities,
        false,
        safetyValidation,
        "standalone (client-injected)");
  }

  /**
   * Creates a store from a caller-managed Cluster client. The caller retains
   * ownership of the client and its custom TLS resources.
   */
  public RedisJobStore(RedisClusterClient client) {
    this(client, new JsonJobSerializer(), defaultCapabilities());
  }

  /**
   * Creates a store from a caller-managed Cluster client. The caller retains
   * ownership of the client and its custom TLS resources.
   */
  public RedisJobStore(
      RedisClusterClient client, JobSerializer serializer, JobStoreCapabilities capabilities) {
    this(
        connectClusterClient(Objects.requireNonNull(client, "client")),
        serializer,
        capabilities,
        false,
        RedisStoreConfig.RedisSafetyValidation.strict(),
        "cluster (client-injected)");
  }

  /**
   * Creates a store from a caller-managed Cluster client with explicit Redis
   * safety-validation behavior. The caller retains ownership of the client.
   */
  public RedisJobStore(
      RedisClusterClient client,
      JobSerializer serializer,
      JobStoreCapabilities capabilities,
      RedisStoreConfig.RedisSafetyValidation safetyValidation) {
    this(
        connectClusterClient(Objects.requireNonNull(client, "client")),
        serializer,
        capabilities,
        false,
        safetyValidation,
        "cluster (client-injected)");
  }

  private record ConnectionHandle(
      AbstractRedisClient client,
      AutoCloseable connection,
      RedisClusterCommands<String, String> commands,
      RedisClusterAsyncCommands<String, String> asyncCommands) {}

  private record ClaimLock(String key, String token) {}

  private static ConnectionHandle connect(RedisStoreConfig config) {
    Objects.requireNonNull(config, "config");
    return switch (config) {
      case RedisStoreConfig.Standalone standalone -> connectConfiguredStandalone(standalone.uri());
      case RedisStoreConfig.Sentinel sentinel -> connectSentinel(sentinel);
      case RedisStoreConfig.Cluster cluster -> connectCluster(cluster);
    };
  }

  private static ConnectionHandle connectStandalone(RedisClient client) {
    StatefulRedisConnection<String, String> connection = client.connect();
    return new ConnectionHandle(client, connection, connection.sync(), connection.async());
  }

  private static ConnectionHandle connectOwned(RedisClient client) {
    try {
      return connectStandalone(client);
    } catch (RuntimeException connectFailure) {
      client.shutdown();
      throw connectFailure;
    }
  }

  private static ConnectionHandle connectConfiguredStandalone(RedisURI uri) {
    try {
      return connectOwned(internalStandaloneClient(uri));
    } catch (RuntimeException connectFailure) {
      throw RedisConnectionConfig.redactedConnectionFailure(
          RedisConnectionConfig.describeUri(uri), connectFailure);
    }
  }

  private static ConnectionHandle connectSentinel(RedisStoreConfig.Sentinel config) {
    try {
      return connectOwned(internalStandaloneClient(RedisConnectionConfig.sentinelUri(config)));
    } catch (RuntimeException connectFailure) {
      throw RedisConnectionConfig.redactedConnectionFailure(
          RedisConnectionConfig.describe(config), connectFailure);
    }
  }

  /**
   * A standalone/sentinel client we own, configured with the bounded command
   * timeout. Client-injected constructors keep the caller's own options.
   */
  private static RedisClient internalStandaloneClient(RedisURI uri) {
    RedisClient client = RedisClient.create(uri);
    client.setOptions(RedisClusterOptions.standaloneOptions());
    return client;
  }

  private static ConnectionHandle connectCluster(RedisStoreConfig.Cluster config) {
    RedisClusterClient client =
        RedisClusterClient.create(RedisConnectionConfig.clusterUris(config));
    client.setOptions(RedisClusterOptions.topologyRefreshing());
    try {
      return connectClusterClient(client);
    } catch (RuntimeException connectFailure) {
      client.shutdown();
      throw RedisConnectionConfig.redactedConnectionFailure(
          RedisConnectionConfig.describe(config), connectFailure);
    }
  }

  private static ConnectionHandle connectClusterClient(RedisClusterClient client) {
    StatefulRedisClusterConnection<String, String> connection = client.connect();
    return new ConnectionHandle(client, connection, connection.sync(), connection.async());
  }

  private RedisJobStore(
      ConnectionHandle handle,
      JobSerializer serializer,
      JobStoreCapabilities capabilities,
      boolean ownsClient,
      RedisStoreConfig.RedisSafetyValidation safetyValidation,
      String topologyDescription) {
    this.client = handle.client();
    this.connection = handle.connection();
    this.commands = handle.commands();
    this.asyncCommands = handle.asyncCommands();
    this.serializer = Objects.requireNonNull(serializer, "serializer");
    this.capabilities = Objects.requireNonNull(capabilities, "capabilities");
    this.ownsClient = ownsClient;
    this.safetyValidation = Objects.requireNonNull(safetyValidation, "safetyValidation");
    this.topologyDescription = Objects.requireNonNull(topologyDescription, "topologyDescription");
    try {
      validateRedisVersion();
      validateRedisSafety();
      RedisStorageFormat.requireCurrent(commands);
    } catch (RuntimeException validationFailure) {
      // A wrong eviction policy is the EXPECTED failure mode on
      // misconfigured Redis (and apps retry startup): the connection
      // and owned client (with its Netty event loops) must not leak.
      try {
        close();
      } catch (RuntimeException closeFailure) {
        validationFailure.addSuppressed(closeFailure);
      }
      throw validationFailure;
    }
  }

  /** Closes the underlying connection (and the client, if this instance owns it). */
  @Override
  public void close() {
    try {
      connection.close();
    } catch (Exception e) {
      throw new IllegalStateException("Failed to close Redis connection", e);
    } finally {
      // The owned client's Netty event loops must not survive a failed
      // connection close.
      if (ownsClient) client.shutdown();
    }
  }

  @Override
  public JobStoreCapabilities capabilities() {
    return capabilities;
  }

  /**
   * The capabilities a Redis store declares unless it is given others: the
   * {@linkplain JobStoreCapabilities#defaults() default} size budgets, without
   * rich search. Change the size with
   * {@link JobStoreCapabilities#withMaxSerializedJobBytes(long)}, which keeps
   * that declaration.
   */
  public static JobStoreCapabilities defaultCapabilities() {
    return new JobStoreCapabilities(
        JobStoreCapabilities.DEFAULT_MAX_SERIALIZED_BYTES,
        JobStoreCapabilities.DEFAULT_MAX_JOB_LOG_BYTES,
        JobStoreCapabilities.DEFAULT_MAX_FAILURE_METADATA_BYTES,
        1000,
        false,
        true,
        true,
        true,
        JobStoreCapabilities.DEFAULT_MAX_METADATA_BYTES,
        JobStoreCapabilities.DEFAULT_MAX_STATE_HISTORY_ENTRIES);
  }

  @Override
  public String describe() {
    return "Redis " + topologyDescription;
  }

  @Override
  public JobStore delegate() {
    return this;
  }

  @Override
  public boolean supportsExternalTransactions() {
    return false;
  }

  /**
   * Redis has a native notification path: Pub/Sub on the engine's wake
   * channel. The returned channel shares this store's client (separate
   * command and pub/sub connections); closing the channel closes only
   * those connections, never the client.
   */
  @Override
  public Optional<RemoteWakeChannel> createRemoteWakeChannel(String channelName) {
    return Optional.of(RedisRemoteWakeChannel.forClient(client, channelName));
  }

  /** Delete every Redis key in Threadmill's namespace. Intended for disposable environments. */
  public long dropThreadmillKeys() {
    // Non-blocking SCAN + batched UNLINK instead of KEYS inside Lua: a
    // dev reset over a large disposable dataset must not stall the
    // server for its full duration.
    RedisClusterCommands<String, String> r = sync();
    var scanArgs = ScanArgs.Builder.matches(RedisKeys.PREFIX + "*").limit(500);
    long removed = 0L;
    KeyScanCursor<String> cursor = r.scan(scanArgs);
    while (true) {
      List<String> keys = cursor.getKeys();
      if (!keys.isEmpty()) {
        Long unlinked = r.unlink(keys.toArray(new String[0]));
        removed += unlinked == null ? 0L : unlinked;
      }
      if (cursor.isFinished()) {
        break;
      }
      cursor = r.scan(cursor, scanArgs);
    }
    return removed;
  }

  @Override
  public void verifyWritable() {
    RedisClusterCommands<String, String> r = sync();
    String key = RedisKeys.PREFIX + "probe:writable";
    try {
      r.set(key, Long.toString(System.nanoTime()), SetArgs.Builder.px(1000));
      r.del(key);
    } catch (RuntimeException e) {
      throw translateCapacity(e);
    }
  }

  // ---------------------------------------------------------------- insert

  @Override
  public void insert(Job job) {
    Objects.requireNonNull(job, "job");
    Names.requireName("queue", job.queue());
    long version = 1L;
    RedisClusterCommands<String, String> r = sync();
    JobSnapshot snapshot = snapshotForInsert(r, job, version);
    List<ClaimLock> locks = List.of();
    while (true) {
      locks = acquireClaimLocks(r, concurrencyClaimLockKeys(List.of(snapshot)));
      JobSnapshot lockedSnapshot;
      try {
        lockedSnapshot = snapshotForInsert(r, job, version);
      } catch (RuntimeException | Error failure) {
        releaseClaimLocksAfterFailure(r, locks, failure);
        throw failure;
      }
      if (concurrencyClaimLockKeys(List.of(lockedSnapshot)).equals(claimLockKeys(locks))) {
        snapshot = lockedSnapshot;
        break;
      }
      releaseClaimLocks(r, locks);
      locks = List.of();
      snapshot = lockedSnapshot;
    }
    try {
      insertSnapshot(r, snapshot);
    } finally {
      releaseClaimLocks(r, locks);
    }
    job.adoptVersion(version);
  }

  private void insertSnapshot(RedisClusterCommands<String, String> r, JobSnapshot snapshot) {
    String body = serializer.serializeJob(snapshot, capabilities);
    Instant stateAt = lastTransitionTime(snapshot, snapshot.currentState());

    String activeKey =
        activeKeyFor(snapshot.currentState(), snapshot.queue(), snapshot.ownerNodeId());
    double activeScore = activeScoreFor(snapshot, stateAt);
    var keys = new String[] {
      RedisKeys.job(snapshot.id()),
      optionalKey(activeKey),
      RedisKeys.byStateTime(snapshot.currentState()),
      RedisKeys.byHandler(snapshot.spec().handlerType()),
      RedisKeys.COUNTS,
      concurrencyPendingKey(snapshot),
      concurrencyWorkflowsKey(snapshot.concurrencyKey()),
      concurrencyWorkflowCountsKey(snapshot.concurrencyKey()),
      awaitingParentKey(snapshot),
      RedisKeys.QUEUES,
      RedisKeys.queueKeys(snapshot.queue()),
      RedisKeys.queueUnkeyed(snapshot.queue()),
      pendingRootKey(snapshot),
      RedisKeys.queueEnqueuedAt(snapshot.queue())
    };
    var args = new String[] {
      snapshot.id().toString(),
      body,
      snapshot.currentState().name(),
      snapshot.queue(),
      snapshot.spec().handlerType(),
      Integer.toString(snapshot.priority()),
      snapshot.scheduledFor() == null
          ? ""
          : Long.toString(snapshot.scheduledFor().toEpochMilli()),
      snapshot.ownerNodeId() == null ? "" : snapshot.ownerNodeId().toString(),
      snapshot.ownerHeartbeatAt() == null
          ? ""
          : Long.toString(snapshot.ownerHeartbeatAt().toEpochMilli()),
      snapshot.lastCheckinAt() == null
          ? ""
          : Long.toString(snapshot.lastCheckinAt().toEpochMilli()),
      Long.toString(stateAt.toEpochMilli()),
      Long.toString(snapshot.createdAt().toEpochMilli()),
      Double.toString(activeScore),
      snapshot.workflowRootId().toString(),
      snapshot.concurrencyKey() == null ? "" : snapshot.concurrencyKey(),
      snapshot.concurrencyMode() == null ? "" : snapshot.concurrencyMode().name(),
      concurrencyPendingMember(snapshot),
      Long.toString(toEpochMicros(stateAt))
    };

    try {
      String result = evalScript(LuaScripts.insert(), ScriptOutputType.VALUE, keys, args);
      if ("EXISTS".equals(result)) {
        throw new IllegalStateException("Job already exists: " + snapshot.id());
      }
    } catch (RuntimeException e) {
      throw translateCapacity(e);
    }
  }

  @Override
  public List<JobId> insertAll(List<Job> jobsToInsert) {
    Objects.requireNonNull(jobsToInsert, "jobs");
    if (jobsToInsert.isEmpty()) return List.of();
    var budget = new BulkInsertBudget(jobsToInsert.size(), capabilities);

    long version = 1L;
    RedisClusterCommands<String, String> r = sync();

    // Pre-serialize everything so OversizedJobException rejects the whole
    // batch before any Redis write.
    var snapshots = new ArrayList<JobSnapshot>(jobsToInsert.size());
    var bodies = new ArrayList<String>(jobsToInsert.size());
    var stateAts = new ArrayList<Instant>(jobsToInsert.size());
    // The script's pre-flight only detects ids that already exist in
    // Redis; an id appearing twice within one batch would be written
    // twice and double-count HINCRBY. Reject it here, like Postgres's
    // primary key does.
    var batchIds = new HashSet<JobId>(jobsToInsert.size());
    for (var j : jobsToInsert) {
      Objects.requireNonNull(j, "job");
      Names.requireName("queue", j.queue());
      if (!batchIds.add(j.id())) {
        throw new IllegalStateException("Duplicate job id in batch: " + j.id());
      }
      JobSnapshot snap = snapshotForInsert(r, j, version);
      String body = serializer.serializeJob(snap, capabilities);
      budget.include(body);
      snapshots.add(snap);
      bodies.add(body);
      stateAts.add(lastTransitionTime(snap, snap.currentState()));
    }

    List<ClaimLock> locks = List.of();
    while (true) {
      locks = acquireClaimLocks(r, concurrencyClaimLockKeys(snapshots));
      var lockedSnapshots = new ArrayList<JobSnapshot>(jobsToInsert.size());
      var lockedBodies = new ArrayList<String>(jobsToInsert.size());
      var lockedStateAts = new ArrayList<Instant>(jobsToInsert.size());
      var lockedBudget = new BulkInsertBudget(jobsToInsert.size(), capabilities);
      try {
        for (var j : jobsToInsert) {
          JobSnapshot snap = snapshotForInsert(r, j, version);
          lockedSnapshots.add(snap);
          var body = serializer.serializeJob(snap, capabilities);
          lockedBudget.include(body);
          lockedBodies.add(body);
          lockedStateAts.add(lastTransitionTime(snap, snap.currentState()));
        }
      } catch (RuntimeException | Error failure) {
        releaseClaimLocksAfterFailure(r, locks, failure);
        throw failure;
      }
      if (concurrencyClaimLockKeys(lockedSnapshots).equals(claimLockKeys(locks))) {
        snapshots = lockedSnapshots;
        bodies = lockedBodies;
        stateAts = lockedStateAts;
        break;
      }
      releaseClaimLocks(r, locks);
      locks = List.of();
      snapshots = lockedSnapshots;
      bodies = lockedBodies;
      stateAts = lockedStateAts;
    }

    try {
      // Pack INSERT_KEYS_PER_JOB keys + INSERT_ARGS_PER_JOB args per job for
      // the batched Lua script; insert_all.lua advances by the same strides.
      int n = snapshots.size();
      var keyList = new ArrayList<String>(n * INSERT_KEYS_PER_JOB);
      var argList = new ArrayList<String>(1 + n * INSERT_ARGS_PER_JOB);
      argList.add(Integer.toString(n));
      for (int i = 0; i < n; i++) {
        JobSnapshot snap = snapshots.get(i);
        Instant stateAt = stateAts.get(i);
        String activeKey = activeKeyFor(snap.currentState(), snap.queue(), snap.ownerNodeId());
        double activeScore = activeScoreFor(snap, stateAt);
        keyList.add(RedisKeys.job(snap.id()));
        keyList.add(optionalKey(activeKey));
        keyList.add(RedisKeys.byStateTime(snap.currentState()));
        keyList.add(RedisKeys.byHandler(snap.spec().handlerType()));
        keyList.add(RedisKeys.COUNTS);
        keyList.add(concurrencyPendingKey(snap));
        keyList.add(concurrencyWorkflowsKey(snap.concurrencyKey()));
        keyList.add(concurrencyWorkflowCountsKey(snap.concurrencyKey()));
        keyList.add(awaitingParentKey(snap));
        keyList.add(RedisKeys.QUEUES);
        keyList.add(RedisKeys.queueKeys(snap.queue()));
        keyList.add(RedisKeys.queueUnkeyed(snap.queue()));
        keyList.add(pendingRootKey(snap));
        keyList.add(RedisKeys.queueEnqueuedAt(snap.queue()));

        argList.add(snap.id().toString());
        argList.add(bodies.get(i));
        argList.add(snap.currentState().name());
        argList.add(snap.queue());
        argList.add(snap.spec().handlerType());
        argList.add(Integer.toString(snap.priority()));
        argList.add(
            snap.scheduledFor() == null ? "" : Long.toString(snap.scheduledFor().toEpochMilli()));
        argList.add(snap.ownerNodeId() == null ? "" : snap.ownerNodeId().toString());
        argList.add(
            snap.ownerHeartbeatAt() == null
                ? ""
                : Long.toString(snap.ownerHeartbeatAt().toEpochMilli()));
        argList.add(
            snap.lastCheckinAt() == null
                ? ""
                : Long.toString(snap.lastCheckinAt().toEpochMilli()));
        argList.add(Long.toString(stateAt.toEpochMilli()));
        argList.add(Long.toString(snap.createdAt().toEpochMilli()));
        argList.add(Double.toString(activeScore));
        argList.add(snap.workflowRootId().toString());
        argList.add(snap.concurrencyKey() == null ? "" : snap.concurrencyKey());
        argList.add(snap.concurrencyMode() == null ? "" : snap.concurrencyMode().name());
        argList.add(concurrencyPendingMember(snap));
        argList.add(Long.toString(toEpochMicros(stateAt)));
      }
      try {
        String result = evalScript(
            LuaScripts.insertAll(),
            ScriptOutputType.VALUE,
            keyList.toArray(new String[0]),
            argList.toArray(new String[0]));
        if (result != null && result.startsWith("EXISTS:")) {
          int idx = Integer.parseInt(result.substring("EXISTS:".length()));
          throw new IllegalStateException("Duplicate job id in batch at index " + idx + ": "
              + snapshots.get(idx).id());
        }
      } catch (RuntimeException e) {
        throw translateCapacity(e);
      }
    } finally {
      releaseClaimLocks(r, locks);
    }
    var ids = new ArrayList<JobId>(jobsToInsert.size());
    for (var j : jobsToInsert) {
      j.adoptVersion(version);
      ids.add(j.id());
    }
    return List.copyOf(ids);
  }

  @Override
  public EnqueueResult enqueueIfAbsent(Job job, String dedupKey, Duration ttl, Instant now) {
    Objects.requireNonNull(job, "job");
    Objects.requireNonNull(ttl, "ttl");
    Objects.requireNonNull(now, "now");
    Names.requireName("queue", job.queue());
    if (dedupKey == null || dedupKey.isBlank()) {
      throw new IllegalArgumentException("dedupKey must not be blank");
    }
    long version = 1L;
    RedisClusterCommands<String, String> r = sync();
    JobSnapshot snapshot = snapshotForInsert(r, job, version);
    List<ClaimLock> locks = List.of();
    while (true) {
      locks = acquireClaimLocks(r, concurrencyClaimLockKeys(List.of(snapshot)));
      JobSnapshot lockedSnapshot;
      try {
        lockedSnapshot = snapshotForInsert(r, job, version);
      } catch (RuntimeException | Error failure) {
        releaseClaimLocksAfterFailure(r, locks, failure);
        throw failure;
      }
      if (concurrencyClaimLockKeys(List.of(lockedSnapshot)).equals(claimLockKeys(locks))) {
        snapshot = lockedSnapshot;
        break;
      }
      releaseClaimLocks(r, locks);
      locks = List.of();
      snapshot = lockedSnapshot;
    }
    try {
      return enqueueIfAbsentSnapshot(r, job, dedupKey, ttl, now, version, snapshot);
    } finally {
      releaseClaimLocks(r, locks);
    }
  }

  private EnqueueResult enqueueIfAbsentSnapshot(
      RedisClusterCommands<String, String> r,
      Job job,
      String dedupKey,
      Duration ttl,
      Instant now,
      long version,
      JobSnapshot snapshot) {
    String body = serializer.serializeJob(snapshot, capabilities);
    Instant stateAt = lastTransitionTime(snapshot, snapshot.currentState());
    String activeKey =
        activeKeyFor(snapshot.currentState(), snapshot.queue(), snapshot.ownerNodeId());
    double activeScore = activeScoreFor(snapshot, stateAt);
    String reply;
    try {
      reply = evalScript(
          LuaScripts.enqueueIfAbsent(),
          ScriptOutputType.VALUE,
          new String[] {
            RedisKeys.dedup(snapshot.queue(), dedupKey),
            RedisKeys.job(snapshot.id()),
            optionalKey(activeKey),
            RedisKeys.byStateTime(snapshot.currentState()),
            RedisKeys.byHandler(snapshot.spec().handlerType()),
            RedisKeys.COUNTS,
            RedisKeys.dedupExpiry(),
            concurrencyPendingKey(snapshot),
            concurrencyWorkflowsKey(snapshot.concurrencyKey()),
            concurrencyWorkflowCountsKey(snapshot.concurrencyKey()),
            awaitingParentKey(snapshot),
            RedisKeys.QUEUES,
            RedisKeys.queueKeys(snapshot.queue()),
            RedisKeys.queueUnkeyed(snapshot.queue()),
            pendingRootKey(snapshot),
            RedisKeys.queueEnqueuedAt(snapshot.queue())
          },
          snapshot.id().toString(),
          body,
          snapshot.currentState().name(),
          snapshot.queue(),
          snapshot.spec().handlerType(),
          Integer.toString(snapshot.priority()),
          snapshot.scheduledFor() == null
              ? ""
              : Long.toString(snapshot.scheduledFor().toEpochMilli()),
          snapshot.ownerNodeId() == null ? "" : snapshot.ownerNodeId().toString(),
          snapshot.ownerHeartbeatAt() == null
              ? ""
              : Long.toString(snapshot.ownerHeartbeatAt().toEpochMilli()),
          snapshot.lastCheckinAt() == null
              ? ""
              : Long.toString(snapshot.lastCheckinAt().toEpochMilli()),
          Long.toString(stateAt.toEpochMilli()),
          Long.toString(snapshot.createdAt().toEpochMilli()),
          Double.toString(activeScore),
          Long.toString(now.plus(ttl).toEpochMilli()),
          Long.toString(now.toEpochMilli()),
          RedisKeys.PREFIX + "job:",
          snapshot.workflowRootId().toString(),
          snapshot.concurrencyKey() == null ? "" : snapshot.concurrencyKey(),
          snapshot.concurrencyMode() == null ? "" : snapshot.concurrencyMode().name(),
          concurrencyPendingMember(snapshot),
          Long.toString(toEpochMicros(stateAt)));
    } catch (RuntimeException e) {
      throw translateCapacity(e);
    }
    if (reply != null && reply.startsWith("COALESCED:")) {
      return new EnqueueResult.Coalesced(JobId.parse(reply.substring("COALESCED:".length())));
    }
    if ("EXISTS".equals(reply)) {
      throw new IllegalStateException("Job already exists: " + job.id());
    }
    job.adoptVersion(version);
    return new EnqueueResult.Created(job.id());
  }

  // ---------------------------------------------------------------- findById

  @Override
  public Optional<Job> findById(JobId id) {
    Objects.requireNonNull(id, "id");
    return readJob(RedisKeys.job(id));
  }

  private Optional<Job> readJob(String key) {
    var fields = sync().hmget(key, "body", "owner_heartbeat_at");
    if (!fields.getFirst().hasValue()) return Optional.empty();
    return Optional.of(readJobWithHeartbeat(
        fields.getFirst().getValue(), fields.get(1).hasValue() ? fields.get(1).getValue() : null));
  }

  private Job readJobWithHeartbeat(String body, String heartbeat) {
    var job = serializer.deserializeJob(body);
    if (heartbeat != null && !heartbeat.isEmpty() && job.ownerNodeId().isPresent()) {
      job.updateHeartbeat(Instant.ofEpochMilli(Long.parseLong(heartbeat)));
    }
    return job;
  }

  // ---------------------------------------------------------------- saveAtomic

  @Override
  public void saveAtomic(Job job, long expectedVersion) {
    Objects.requireNonNull(job, "job");
    long nextVersion = expectedVersion + 1;
    JobSnapshot snapshot = withVersion(job, nextVersion);
    // Serialize BEFORE any Redis call so OversizedJobException can't corrupt state.
    String body = serializer.serializeJob(snapshot, capabilities);

    // Find the prior persisted state from the hash; needed to compute the old structures to remove.
    RedisClusterCommands<String, String> r = sync();
    Map<String, String> hash = r.hgetall(RedisKeys.job(job.id()));
    if (hash == null || hash.isEmpty()) {
      throw new StaleJobException(job.id(), expectedVersion);
    }
    var oldState = JobState.valueOf(hash.get("state"));
    String oldQueue = hash.get("queue");
    String oldOwnerNode = hash.get("owner_node_id");
    NodeId oldOwnerNodeId =
        (oldOwnerNode == null || oldOwnerNode.isEmpty()) ? null : NodeId.parse(oldOwnerNode);
    String oldConcurrencyKey = blankToNull(hash.get("concurrency_key"));
    String oldConcurrencyMode = blankToNull(hash.get("concurrency_mode"));
    String oldWorkflowRoot = hash.get("workflow_root_id");

    String newActive =
        activeKeyFor(snapshot.currentState(), snapshot.queue(), snapshot.ownerNodeId());
    String newPerNode =
        (snapshot.currentState() == JobState.PROCESSING && snapshot.ownerNodeId() != null)
            ? RedisKeys.processingFor(snapshot.ownerNodeId())
            : RedisKeys.NO_KEY;
    String oldActive = activeKeyFor(oldState, oldQueue, oldOwnerNodeId);
    String oldPerNode = (oldState == JobState.PROCESSING && oldOwnerNodeId != null)
        ? RedisKeys.processingFor(oldOwnerNodeId)
        : RedisKeys.NO_KEY;

    Instant stateAt = lastTransitionTime(snapshot, snapshot.currentState());
    double newScore = activeScoreFor(snapshot, stateAt);

    var keys = new String[] {
      RedisKeys.job(snapshot.id()),
      optionalKey(newActive),
      newPerNode,
      RedisKeys.byStateTime(snapshot.currentState()),
      optionalKey(oldActive),
      oldPerNode,
      RedisKeys.byStateTime(oldState),
      RedisKeys.COUNTS,
      concurrencyPendingKey(oldConcurrencyKey),
      concurrencyPendingKey(snapshot),
      concurrencyCountersKey(oldConcurrencyKey),
      concurrencyWorkflowsKey(oldConcurrencyKey),
      concurrencyWorkflowCountsKey(oldConcurrencyKey),
      concurrencyWorkflowCountsKey(snapshot.concurrencyKey()),
      awaitingParentKey(snapshot),
      RedisKeys.QUEUES,
      RedisKeys.queueKeys(oldQueue),
      RedisKeys.queueKeys(snapshot.queue()),
      RedisKeys.queueUnkeyed(oldQueue),
      RedisKeys.queueUnkeyed(snapshot.queue()),
      pendingRootKey(oldConcurrencyKey, oldWorkflowRoot, snapshot.id()),
      pendingRootKey(snapshot),
      RedisKeys.queueEnqueuedAt(oldQueue),
      RedisKeys.queueEnqueuedAt(snapshot.queue())
    };
    var args = new String[] {
      snapshot.id().toString(),
      Long.toString(expectedVersion),
      Long.toString(nextVersion),
      body,
      snapshot.currentState().name(),
      snapshot.queue(),
      Integer.toString(snapshot.priority()),
      snapshot.scheduledFor() == null
          ? ""
          : Long.toString(snapshot.scheduledFor().toEpochMilli()),
      snapshot.ownerNodeId() == null ? "" : snapshot.ownerNodeId().toString(),
      snapshot.ownerHeartbeatAt() == null
          ? ""
          : Long.toString(snapshot.ownerHeartbeatAt().toEpochMilli()),
      snapshot.lastCheckinAt() == null
          ? ""
          : Long.toString(snapshot.lastCheckinAt().toEpochMilli()),
      Long.toString(stateAt.toEpochMilli()),
      Double.toString(newScore),
      oldState.name(),
      snapshot.workflowRootId().toString(),
      snapshot.concurrencyKey() == null ? "" : snapshot.concurrencyKey(),
      snapshot.concurrencyMode() == null ? "" : snapshot.concurrencyMode().name(),
      oldConcurrencyKey == null ? "" : oldConcurrencyKey,
      oldConcurrencyMode == null ? "" : oldConcurrencyMode,
      oldWorkflowRoot == null ? "" : oldWorkflowRoot,
      concurrencyPendingMember(oldConcurrencyMode, snapshot.id()),
      concurrencyPendingMember(snapshot),
      Long.toString(toEpochMicros(stateAt))
    };

    String result;
    try {
      result = evalScript(LuaScripts.saveAtomic(), ScriptOutputType.VALUE, keys, args);
    } catch (RuntimeException e) {
      throw translateCapacity(e);
    }
    if ("VANISHED".equals(result) || "STALE".equals(result)) {
      throw new StaleJobException(job.id(), expectedVersion);
    }
    job.adoptVersion(nextVersion);
  }

  // ---------------------------------------------------------------- softDelete

  @Override
  public boolean softDelete(JobId id) {
    RedisClusterCommands<String, String> r = sync();
    // The read -> transition -> serialize -> eval sequence is the only
    // read-modify-write in the store, so the script compares the version
    // it observes against the one this read saw and returns -2 on a
    // mismatch; we re-read and retry until the delete commits or the job
    // reports a non-deletable state.
    long lastExpectedVersion = 0L;
    for (int attempt = 0; attempt < 20; attempt++) {
      Map<String, String> hash = r.hgetall(RedisKeys.job(id));
      if (hash == null || hash.isEmpty()) return false;

      String body = hash.get("body");
      long expectedVersion = Long.parseLong(hash.get("version"));
      lastExpectedVersion = expectedVersion;
      Job j = serializer.deserializeJob(body);
      if (j.currentState() == JobState.DELETED) return false;
      var now = Instant.now();
      j.transitionTo(JobState.DELETED, now, "user.delete", null);
      long nextVersion = expectedVersion + 1;
      JobSnapshot snapshot = withVersion(j, nextVersion);
      String newBody = serializer.serializeJob(snapshot, capabilities);

      var oldState = JobState.valueOf(hash.get("state"));
      String oldQueue = hash.get("queue");
      String oldOwnerNode = hash.get("owner_node_id");
      NodeId oldOwnerNodeId =
          (oldOwnerNode == null || oldOwnerNode.isEmpty()) ? null : NodeId.parse(oldOwnerNode);
      String oldConcurrencyKey = blankToNull(hash.get("concurrency_key"));
      String oldConcurrencyMode = blankToNull(hash.get("concurrency_mode"));
      String oldWorkflowRoot = hash.get("workflow_root_id");
      String oldActive = activeKeyFor(oldState, oldQueue, oldOwnerNodeId);
      String oldPerNode = (oldState == JobState.PROCESSING && oldOwnerNodeId != null)
          ? RedisKeys.processingFor(oldOwnerNodeId)
          : RedisKeys.NO_KEY;

      var keys = new String[] {
        RedisKeys.job(id),
        optionalKey(oldActive),
        oldPerNode,
        RedisKeys.byStateTime(oldState),
        RedisKeys.byStateTime(JobState.DELETED),
        RedisKeys.COUNTS,
        concurrencyPendingKey(oldConcurrencyKey),
        concurrencyCountersKey(oldConcurrencyKey),
        concurrencyWorkflowsKey(oldConcurrencyKey),
        concurrencyWorkflowCountsKey(oldConcurrencyKey),
        awaitingParentKey(snapshot),
        RedisKeys.queueKeys(oldQueue),
        RedisKeys.queueUnkeyed(oldQueue),
        pendingRootKey(oldConcurrencyKey, oldWorkflowRoot, id),
        RedisKeys.queueEnqueuedAt(oldQueue)
      };
      var args = new String[] {
        id.toString(),
        newBody,
        Long.toString(now.toEpochMilli()),
        oldState.name(),
        oldConcurrencyKey == null ? "" : oldConcurrencyKey,
        oldConcurrencyMode == null ? "" : oldConcurrencyMode,
        oldWorkflowRoot == null ? "" : oldWorkflowRoot,
        concurrencyPendingMember(oldConcurrencyMode, id),
        Long.toString(expectedVersion)
      };
      Long result = evalScript(LuaScripts.softDelete(), ScriptOutputType.INTEGER, keys, args);
      if (result == null) return false;
      if (result == 1L) return true;
      if (result == 0L || result == -1L) return false;
      // -2: the version moved under us — re-read and retry.
    }
    throw new StaleJobException(id, lastExpectedVersion);
  }

  // ---------------------------------------------------------------- claim

  @Override
  public List<Job> claimReady(NodeId nodeId, String queue, int max, Instant heartbeatAt) {
    Objects.requireNonNull(nodeId, "nodeId");
    Names.requireName("queue", queue);
    Objects.requireNonNull(heartbeatAt, "heartbeatAt");
    if (max <= 0) return List.of();
    if (Boolean.TRUE.equals(sync().hexists(RedisKeys.QUEUE_PAUSES, queue))) {
      return List.of();
    }
    int cap = Math.min(max, capabilities.maxClaimBatch());

    RedisClusterCommands<String, String> r = sync();
    List<Job> result = new ArrayList<>(cap);
    for (int attempt = 0; attempt < 20; attempt++) {
      int before = result.size();
      boolean blocked = false;
      for (ClaimCandidate candidate : gatherClaimCandidates(r, queue, cap - before)) {
        if (result.size() >= cap) break;
        blocked |= tryClaim(r, queue, candidate.id(), nodeId, heartbeatAt, result);
      }
      if (result.size() >= cap || result.size() == before && (!blocked || !result.isEmpty())) {
        return result;
      }
      if (result.size() > before) continue;
      LockSupport.parkNanos(Duration.ofMillis(2).toNanos());
    }
    return result;
  }

  /** A claimable candidate id ordered by its queue-ZSET score (priority, then job id). */
  private record ClaimCandidate(double queueScore, String id) {}

  /**
   * Positional key / arg protocol shared with {@code insert.lua} and
   * {@code insert_all.lua}: the batch script advances by exactly these strides.
   */
  static final int INSERT_KEYS_PER_JOB = 14;

  static final int INSERT_ARGS_PER_JOB = 18;

  /** Node heartbeat and node layout keys share this TTL. */
  private static final long NODE_HEARTBEAT_TTL_SECONDS = 60;

  /** Stale age-index heads dropped per {@code oldestEnqueuedAt} read before giving up. */
  private static final int MAX_STALE_AGE_HEADS_PER_READ = 1_000;

  private static final int MIN_KEYS_PER_CLAIM_PASS = 32;
  private static final int MAX_KEYS_PER_CLAIM_PASS = 256;
  private static final int MAX_TRACKED_QUEUE_CURSORS = 1024;

  /**
   * Gathers bounded unkeyed heads and queue-local keyed windows. Registry
   * enumeration uses a lexicographic ordered-ZSET cursor, and per-key rank
   * windows rotate to reach active-hold members behind blocked heads. Reads
   * and queue-score probes are pipelined. Lua remains the admission authority.
   */
  private List<ClaimCandidate> gatherClaimCandidates(
      RedisClusterCommands<String, String> r, String queue, int cap) {
    var candidates = new ArrayList<ClaimCandidate>();
    List<ScoredValue<String>> unkeyed =
        r.zrangeWithScores(RedisKeys.queueUnkeyed(queue), 0, cap - 1L);
    if (unkeyed != null) {
      for (ScoredValue<String> entry : unkeyed) {
        candidates.add(new ClaimCandidate(entry.getScore(), entry.getValue()));
      }
    }
    List<String> registeredKeys = scanRegisteredKeys(r, queue, cap);
    Map<String, LinkedHashSet<String>> admissible =
        admissibleIdsForKeys(queue, registeredKeys, cap);
    var scoreReads = new LinkedHashMap<String, RedisFuture<Double>>();
    for (var ids : admissible.values()) {
      for (String id : ids) {
        scoreReads.computeIfAbsent(
            id, candidate -> asyncCommands.zscore(RedisKeys.queue(queue), candidate));
      }
    }
    awaitAll(scoreReads.values());
    for (var scoreRead : scoreReads.entrySet()) {
      // The queue-ZSET score doubles as the "ENQUEUED in this queue"
      // filter: another queue's admissible job is ignored here.
      Double score = resultOf(scoreRead.getValue());
      if (score != null) {
        candidates.add(new ClaimCandidate(score, scoreRead.getKey()));
      }
    }
    candidates.sort(
        Comparator.comparingDouble(ClaimCandidate::queueScore).thenComparing(ClaimCandidate::id));
    return candidates;
  }

  private List<String> scanRegisteredKeys(
      RedisClusterCommands<String, String> r, String queue, int cap) {
    int count = Math.max(MIN_KEYS_PER_CLAIM_PASS, (int)
        Math.min(MAX_KEYS_PER_CLAIM_PASS, Math.max(0L, (long) cap * 8L)));
    synchronized (claimKeyScanCursors) {
      var after = claimKeyScanCursors.get(queue);
      var range = after == null
          ? Range.<String>unbounded()
          : Range.from(Range.Boundary.excluding(after), Range.Boundary.<String>unbounded());
      var keys = r.zrangebylex(RedisKeys.orderedQueueKeys(queue), range, Limit.create(0, count));
      if (keys.isEmpty() && after != null) {
        keys = r.zrangebylex(
            RedisKeys.orderedQueueKeys(queue), Range.unbounded(), Limit.create(0, count));
      }
      if (keys.size() < count) claimKeyScanCursors.remove(queue);
      else claimKeyScanCursors.put(queue, keys.getLast());
      while (claimKeyScanCursors.size() > MAX_TRACKED_QUEUE_CURSORS) {
        claimKeyScanCursors.remove(claimKeyScanCursors.keySet().iterator().next());
      }
      return keys;
    }
  }

  /**
   * Bounded queue-local ready windows. Rotation reaches members of active holds
   * behind blocked heads without enumerating all workflow roots. Lua performs
   * the authoritative constant-size admission probes for each candidate.
   */
  private Map<String, LinkedHashSet<String>> admissibleIdsForKeys(
      String queue, List<String> keys, int cap) {
    var idsByKey = new LinkedHashMap<String, LinkedHashSet<String>>();
    if (keys.isEmpty()) return idsByKey;
    int size = Math.max(1, (cap + keys.size() - 1) / keys.size());
    var reads = new LinkedHashMap<String, RedisFuture<List<String>>>();
    var offsets = new HashMap<String, Long>();
    synchronized (claimCandidateOffsets) {
      for (var key : keys) {
        var index = RedisKeys.concurrencyReady(key, queue);
        long offset = claimCandidateOffsets.getOrDefault(index, 0L);
        offsets.put(key, offset);
        reads.put(key, asyncCommands.zrange(index, offset, offset + size - 1));
      }
    }
    awaitAll(reads.values());
    // A shrinking queue may have removed the cursor's rank. Wrap immediately,
    // with at most one additional bounded read per key.
    for (var key : keys) {
      if (resultOf(reads.get(key)).isEmpty() && offsets.get(key) != 0) {
        offsets.put(key, 0L);
        reads.put(key, asyncCommands.zrange(RedisKeys.concurrencyReady(key, queue), 0, size - 1));
      }
    }
    awaitAll(reads.values());
    synchronized (claimCandidateOffsets) {
      for (var key : keys) {
        var members = resultOf(reads.get(key));
        var index = RedisKeys.concurrencyReady(key, queue);
        if (members.size() < size) claimCandidateOffsets.remove(index);
        else claimCandidateOffsets.put(index, offsets.get(key) + members.size());
        var ids = new LinkedHashSet<String>();
        for (var member : members) ids.add(memberJobId(member));
        idsByKey.put(key, ids);
      }
      while (claimCandidateOffsets.size() > MAX_TRACKED_QUEUE_CURSORS) {
        claimCandidateOffsets.remove(claimCandidateOffsets.keySet().iterator().next());
      }
    }
    return idsByKey;
  }

  private static void awaitAll(Iterable<? extends RedisFuture<?>> futures) {
    var completions = new ArrayList<CompletableFuture<?>>();
    for (var future : futures) {
      completions.add(future.toCompletableFuture());
    }
    CompletableFuture.allOf(completions.toArray(CompletableFuture[]::new)).join();
  }

  private static <T> T resultOf(RedisFuture<T> future) {
    return future.toCompletableFuture().join();
  }

  private static String memberJobId(String pendingMember) {
    int sep = pendingMember.indexOf(':');
    return sep < 0 ? pendingMember : pendingMember.substring(0, sep);
  }

  /**
   * Attempts to claim one candidate: read, validate, lock the key (keyed
   * jobs only), prepare the PROCESSING body, and commit through
   * claim_commit.lua. Returns {@code true} when the attempt was blocked by
   * concurrency (lock contention or a BLOCKED admission reply) so the
   * caller's retry loop can spin briefly instead of reporting an empty
   * queue.
   */
  private boolean tryClaim(
      RedisClusterCommands<String, String> r,
      String queue,
      String idStr,
      NodeId nodeId,
      Instant heartbeatAt,
      List<Job> result) {
    var id = JobId.parse(idStr);
    String jobKey = RedisKeys.job(id);
    Map<String, String> hash = r.hgetall(jobKey);
    if (hash == null || hash.isEmpty()) return false;
    if (!"ENQUEUED".equals(hash.get("state"))) return false;
    String oldBody = hash.get("body");
    String oldVersion = hash.get("version");
    if (oldBody == null || oldVersion == null) return false;
    long newVersion = Long.parseLong(oldVersion) + 1L;
    Job j;
    try {
      j = serializer.deserializeJob(oldBody);
    } catch (RuntimeException corrupt) {
      // An undeserializable body must not unwind the whole claim
      // (stranding earlier same-pass claims in PROCESSING) or wedge the
      // queue. Quarantine it (no body deserialize) and move on.
      quarantineUnreadable(r, id, queue, oldVersion, heartbeatAt, hash);
      return false;
    }
    String lockKey = j.concurrencyKey().map(RedisKeys::concurrencyClaimLock).orElse(null);
    String lockToken = lockKey == null ? null : UUID.randomUUID().toString();
    if (lockKey != null && !tryClaimLock(r, lockKey, lockToken)) {
      return true;
    }
    try {
      j.transitionTo(JobState.PROCESSING, heartbeatAt, "engine.claim", null);
      j.assignOwner(nodeId, heartbeatAt);
      j.incrementAttempts();
      JobSnapshot snap = withVersion(j, newVersion);
      String newBody;
      try {
        newBody = serializer.serializeJob(snap, capabilities);
      } catch (OversizedJobException | SerializationException poison) {
        // Earlier candidates may already be committed. Keep their return
        // values and durably remove this poison from the claim index.
        quarantineUnreadable(r, id, queue, oldVersion, heartbeatAt, hash);
        return false;
      }
      String concurrencyKey = snap.concurrencyKey();
      String reply = evalScript(
          LuaScripts.claimCommit(),
          ScriptOutputType.VALUE,
          new String[] {
            jobKey,
            RedisKeys.queue(queue),
            RedisKeys.PROCESSING_ALL,
            RedisKeys.processingFor(nodeId),
            RedisKeys.byStateTime(JobState.ENQUEUED),
            RedisKeys.byStateTime(JobState.PROCESSING),
            RedisKeys.COUNTS,
            concurrencyCountersKey(concurrencyKey),
            concurrencyPendingKey(concurrencyKey),
            concurrencyWorkflowsKey(concurrencyKey),
            concurrencyWorkflowCountsKey(concurrencyKey),
            RedisKeys.queueKeys(queue),
            RedisKeys.queueUnkeyed(queue),
            pendingRootKey(snap),
            RedisKeys.queueEnqueuedAt(queue),
            RedisKeys.CONCURRENCY_COUNTERS
          },
          idStr,
          oldVersion,
          Long.toString(newVersion),
          newBody,
          nodeId.toString(),
          Long.toString(heartbeatAt.toEpochMilli()),
          Integer.toString(snap.attempts()),
          concurrencyKey == null ? "" : concurrencyKey,
          snap.concurrencyMode() == null ? "" : snap.concurrencyMode().name(),
          snap.workflowRootId().toString(),
          concurrencyPendingMember(snap));
      if ("OK".equals(reply)) {
        result.add(serializer.deserializeJob(newBody));
        return false;
      }
      return "BLOCKED".equals(reply);
    } finally {
      if (lockKey != null) {
        releaseClaimLock(r, lockKey, lockToken);
      }
    }
  }

  // ---------------------------------------------------------------- queue pauses

  @Override
  public void pauseQueue(String queue, String reason) {
    Names.requireName("queue", queue);
    sync().hset(RedisKeys.QUEUE_PAUSES, queue, reason == null ? "" : reason);
  }

  @Override
  public void resumeQueue(String queue) {
    Names.requireName("queue", queue);
    sync().hdel(RedisKeys.QUEUE_PAUSES, queue);
  }

  @Override
  public Set<String> listPausedQueues() {
    var keys = sync().hkeys(RedisKeys.QUEUE_PAUSES);
    return keys == null ? Set.of() : Set.copyOf(keys);
  }

  @Override
  public void touchExecutionHeartbeats(NodeId nodeId, Map<JobId, Long> activeClaims, Instant now) {
    Objects.requireNonNull(nodeId, "nodeId");
    Objects.requireNonNull(now, "now");
    var claims = ExecutionHeartbeats.snapshot(activeClaims);
    if (claims.isEmpty()) return;
    var keys = new ArrayList<String>();
    keys.add(RedisKeys.processingFor(nodeId));
    keys.add(RedisKeys.PROCESSING_ALL);
    var args = new ArrayList<String>();
    args.add(nodeId.toString());
    args.add(Long.toString(now.toEpochMilli()));
    claims.forEach((id, version) -> {
      keys.add(RedisKeys.job(id));
      args.add(id.toString());
      args.add(Long.toString(version));
    });
    evalScript(
        LuaScripts.touchExecutionHeartbeats(),
        ScriptOutputType.INTEGER,
        keys.toArray(String[]::new),
        args.toArray(String[]::new));
  }

  @Override
  public void touchOwnerHeartbeat(NodeId nodeId, Instant now) {
    Objects.requireNonNull(nodeId, "nodeId");
    Objects.requireNonNull(now, "now");
    RedisClusterCommands<String, String> r = sync();
    evalScript(
        LuaScripts.touchHeartbeat(),
        ScriptOutputType.INTEGER,
        new String[] {RedisKeys.processingFor(nodeId), RedisKeys.PROCESSING_ALL},
        Long.toString(now.toEpochMilli()),
        RedisKeys.PREFIX + "job:");
  }

  @Override
  public boolean saveExecutionUpdate(Job job, NodeId nodeId) {
    Objects.requireNonNull(job, "job");
    Objects.requireNonNull(nodeId, "nodeId");
    var incoming = job.snapshot();
    var jobKey = RedisKeys.job(job.id());
    for (int retry = 0; retry < 3; retry++) {
      var fields =
          sync().hmget(jobKey, "owner_heartbeat_at", "last_checkin_at", "execution_revision");
      var oldHeartbeat = fields.get(0).hasValue() ? fields.get(0).getValue() : "";
      var oldCheckIn = fields.get(1).hasValue() ? fields.get(1).getValue() : "";
      long revision = fields.get(2).hasValue() ? Long.parseLong(fields.get(2).getValue()) : 0;
      if (revision != incoming.executionRevision()) return false;
      if (!oldCheckIn.isEmpty()
          && (incoming.lastCheckinAt() == null
              || incoming.lastCheckinAt().toEpochMilli() < Long.parseLong(oldCheckIn)))
        return false;
      var heartbeat = incoming.ownerHeartbeatAt();
      if (!oldHeartbeat.isEmpty()) {
        var persisted = Instant.ofEpochMilli(Long.parseLong(oldHeartbeat));
        if (heartbeat == null || heartbeat.isBefore(persisted)) heartbeat = persisted;
      }
      var updated = incoming.withExecutionUpdate(revision + 1, heartbeat);
      var body = serializer.serializeJob(updated, capabilities);
      Long result = evalScript(
          """
          if redis.call('HGET', KEYS[1], 'state') ~= 'PROCESSING' then return 0 end
          if redis.call('HGET', KEYS[1], 'owner_node_id') ~= ARGV[1] then return 0 end
          if redis.call('HGET', KEYS[1], 'version') ~= ARGV[6] then return 0 end
          if (redis.call('HGET', KEYS[1], 'execution_revision') or '0') ~= ARGV[7] then return 0 end
          -- A node heartbeat raced the read/merge. Retry from its new scalar.
          if (redis.call('HGET', KEYS[1], 'owner_heartbeat_at') or '') ~= ARGV[8] then return -1 end
          redis.call('HSET', KEYS[1], 'body', ARGV[2], 'owner_heartbeat_at', ARGV[3],
              'last_checkin_at', ARGV[4], 'execution_revision', ARGV[9])
          redis.call('ZADD', KEYS[2], ARGV[3], ARGV[5])
          redis.call('ZADD', KEYS[3], ARGV[3], ARGV[5])
          return 1
          """,
          ScriptOutputType.INTEGER,
          new String[] {jobKey, RedisKeys.PROCESSING_ALL, RedisKeys.processingFor(nodeId)},
          nodeId.toString(),
          body,
          heartbeat == null ? "" : Long.toString(heartbeat.toEpochMilli()),
          incoming.lastCheckinAt() == null
              ? ""
              : Long.toString(incoming.lastCheckinAt().toEpochMilli()),
          job.id().toString(),
          Long.toString(incoming.version()),
          Long.toString(revision),
          oldHeartbeat,
          Long.toString(updated.executionRevision()));
      if (result != null && result == 1L) {
        job.adoptExecutionRevision(updated.executionRevision());
        return true;
      }
      if (result == null || result != -1L) return false;
    }
    return false;
  }

  @Override
  public void recordNodeHeartbeat(NodeId nodeId, Instant now) {
    RedisClusterCommands<String, String> r = sync();
    try {
      r.set(
          RedisKeys.nodeHeartbeat(nodeId),
          Long.toString(now.toEpochMilli()),
          SetArgs.Builder.ex(NODE_HEARTBEAT_TTL_SECONDS));
      r.sadd(RedisKeys.NODES, nodeId.toString());
    } catch (RuntimeException e) {
      throw translateCapacity(e);
    }
  }

  @Override
  public Optional<Instant> readNodeHeartbeat(NodeId nodeId) {
    String value = sync().get(RedisKeys.nodeHeartbeat(nodeId));
    return value == null
        ? Optional.empty()
        : Optional.of(Instant.ofEpochMilli(Long.parseLong(value)));
  }

  @Override
  public boolean acquireOrRenewMaintenanceLease(NodeId nodeId, Duration leaseDuration) {
    Objects.requireNonNull(nodeId, "nodeId");
    Mutexes.requirePositive(leaseDuration);
    String reply = evalScript(
        LuaScripts.leaseAcquire(),
        ScriptOutputType.VALUE,
        new String[] {RedisKeys.MAINTENANCE_LEASE},
        nodeId.toString(),
        Long.toString(leaseDuration.toMillis()));
    return "OK".equals(reply);
  }

  @Override
  public void releaseMaintenanceLease(NodeId nodeId) {
    Objects.requireNonNull(nodeId, "nodeId");
    evalScript(
        LuaScripts.leaseRelease(),
        ScriptOutputType.VALUE,
        new String[] {RedisKeys.MAINTENANCE_LEASE},
        nodeId.toString());
  }

  @Override
  public Optional<NodeId> readMaintenanceLeaseOwner() {
    String holder = sync().get(RedisKeys.MAINTENANCE_LEASE);
    return holder == null ? Optional.empty() : Optional.of(NodeId.parse(holder));
  }

  // ---------------------------------------------------------------- housekeeping

  @Override
  public List<Job> findDueForPromotion(Instant now, int max) {
    Objects.requireNonNull(now, "now");
    if (max <= 0) return List.of();
    RedisClusterCommands<String, String> r = sync();
    List<String> ids = r.zrangebyscore(
        RedisKeys.SCHEDULED,
        Range.create(Double.NEGATIVE_INFINITY, (double) now.toEpochMilli()),
        Limit.create(0, max));
    if (ids == null || ids.isEmpty()) return List.of();
    List<Job> out = new ArrayList<>(ids.size());
    for (String idStr : ids) {
      String body = r.hget(RedisKeys.PREFIX + "job:" + idStr, "body");
      if (body != null) {
        out.add(serializer.deserializeJob(body));
      } else {
        // Self-heal a dangling id (no job hash) so it does not occupy a
        // unit of the bounded promotion budget every maintenance tick —
        // the same self-heal findOrphaned applies to the PROCESSING index.
        r.zrem(RedisKeys.SCHEDULED, idStr);
      }
    }
    return out;
  }

  @Override
  public List<Job> findOrphaned(Instant heartbeatExpiry, int max) {
    Objects.requireNonNull(heartbeatExpiry, "heartbeatExpiry");
    if (max <= 0) return List.of();
    RedisClusterCommands<String, String> r = sync();
    List<String> ids = r.zrangebyscore(
        RedisKeys.PROCESSING_ALL,
        Range.create(Double.NEGATIVE_INFINITY, (double) heartbeatExpiry.toEpochMilli()),
        Limit.create(0, max));
    if (ids == null || ids.isEmpty()) return List.of();
    List<Job> out = new ArrayList<>(ids.size());
    for (String idStr : ids) {
      var loaded = readJob(RedisKeys.PREFIX + "job:" + idStr);
      if (loaded.isPresent()) {
        var job = loaded.orElseThrow();
        if (job.ownerHeartbeatAt().filter(at -> at.isAfter(heartbeatExpiry)).isEmpty())
          out.add(job);
      } else {
        // Self-heal historical corruption: a dangling id with no job
        // hash must not consume the orphan-scan budget every cycle.
        r.zrem(RedisKeys.PROCESSING_ALL, idStr);
      }
    }
    return out;
  }

  // ---------------------------------------------------------------- counts & search

  @Override
  public Map<JobState, Long> countsByState() {
    Map<String, String> all = sync().hgetall(RedisKeys.COUNTS);
    var out = new EnumMap<JobState, Long>(JobState.class);
    for (JobState s : JobState.values()) out.put(s, 0L);
    if (all == null) return out;
    for (var e : all.entrySet()) {
      out.put(JobState.valueOf(e.getKey()), Long.parseLong(e.getValue()));
    }
    return out;
  }

  @Override
  public Map<String, Long> queueDepths() {
    Map<String, Long> depths = new HashMap<>();
    RedisClusterCommands<String, String> r = sync();
    for (String queue : r.smembers(RedisKeys.QUEUES)) {
      long depth = r.zcard(RedisKeys.queue(queue));
      if (depth > 0) {
        depths.put(queue, depth);
      } else {
        // The registry would otherwise grow forever with
        // high-cardinality dynamic queue names. The prune is a Lua
        // compare-and-remove so it cannot race an insert that just
        // re-populated the queue; a later insert re-SADDs anyway.
        evalScript(
            LuaScripts.queuePrune(),
            ScriptOutputType.INTEGER,
            new String[] {RedisKeys.queue(queue), RedisKeys.QUEUES},
            queue);
      }
    }
    return depths;
  }

  @Override
  public List<String> listEnqueuedQueues() {
    return queueDepths().keySet().stream().sorted().toList();
  }

  @Override
  public List<Job> scanJobs(JobState state, JobId after, int max) {
    Objects.requireNonNull(state, "state");
    int limit = Math.clamp(max, 0, 500);
    if (limit == 0) return List.of();
    var range = after == null
        ? Range.<String>unbounded()
        : Range.from(
            Range.Boundary.excluding(after.toString()), Range.Boundary.<String>unbounded());
    var ids = sync()
        .zrangebylex(
            RedisKeys.byStateTime(state) + RedisKeys.IDS_SUFFIX, range, Limit.create(0, limit));
    return loadJobs(ids).stream().filter(job -> job.currentState() == state).toList();
  }

  @Override
  public List<CronTask> scanCronTasks(String after, int max) {
    int limit = Math.clamp(max, 0, 500);
    if (limit == 0) return List.of();
    var range = after == null
        ? Range.<String>unbounded()
        : Range.from(Range.Boundary.excluding(after), Range.Boundary.<String>unbounded());
    var result = new ArrayList<CronTask>();
    for (var name : sync().zrangebylex(CRON_TASKS_ORDERED, range, Limit.create(0, limit))) {
      findCronTask(name).ifPresent(result::add);
    }
    return result;
  }

  @Override
  public List<Job> searchJobs(JobSearch search) {
    Objects.requireNonNull(search, "search");
    var r = sync();
    var jobs = new ArrayList<Job>();
    if (search.state() == null || search.queue() != null || search.handlerType() != null)
      throw new IllegalArgumentException(
          "Redis search supports state-only queries; queue and handler filters require a rich-search backend");
    long start = search.offset();
    long stop = (long) search.offset() + search.limit() - 1L;
    for (String id : r.zrevrange(RedisKeys.byStateTime(search.state()), start, stop)) {
      appendSearchMatch(search, r, jobs, RedisKeys.job(JobId.parse(id)));
    }
    // Preserve the index's global order across page boundaries: newest
    // millisecond first, then descending canonical id for equal scores.
    return List.copyOf(jobs);
  }

  private void appendSearchMatch(
      JobSearch search, RedisClusterCommands<String, String> r, List<Job> jobs, String jobKey) {
    Map<String, String> hash = r.hgetall(jobKey);
    if (hash == null || hash.isEmpty()) return;
    JobState state = JobState.valueOf(hash.get("state"));
    if (!search.matchesState(state)) return;
    if (!search.matchesQueue(hash.get("queue"))) return;
    if (!search.matchesHandler(hash.get("handler_signature"))) return;
    String body = hash.get("body");
    if (body != null) jobs.add(readJobWithHeartbeat(body, hash.get("owner_heartbeat_at")));
  }

  @Override
  public Optional<Instant> oldestEnqueuedAt(String queue) {
    Names.requireName("queue", queue);
    // The queue ZSET is priority-ordered, so its head is the oldest
    // HIGHEST-PRIORITY job, not the oldest enqueued. The per-queue age
    // index is scored by current_state_at and maintained inside the same
    // atomic scripts as queue membership, so this is one O(log N) head
    // read regardless of backlog depth.
    List<ScoredValue<String>> head =
        sync().zrangeWithScores(RedisKeys.queueEnqueuedAt(queue), 0, 0);
    if (head == null || head.isEmpty()) return Optional.empty();
    return Optional.of(Instant.ofEpochMilli((long) head.getFirst().getScore()));
  }

  @Override
  public Optional<Instant> oldestMaintenanceAt(JobState state) {
    Objects.requireNonNull(state, "state");
    String key = state == JobState.SCHEDULED ? RedisKeys.SCHEDULED : RedisKeys.byStateTime(state);
    var head = sync().zrangeWithScores(key, 0, 0);
    return head.isEmpty()
        ? Optional.empty()
        : Optional.of(Instant.ofEpochMilli((long) head.getFirst().getScore()));
  }

  @Override
  public Optional<Instant> oldestProcessingHeartbeat() {
    List<String> ids = sync().zrange(RedisKeys.PROCESSING_ALL, 0, 0);
    if (ids == null || ids.isEmpty()) return Optional.empty();
    Double score = sync().zscore(RedisKeys.PROCESSING_ALL, ids.get(0));
    return score == null ? Optional.empty() : Optional.of(Instant.ofEpochMilli(score.longValue()));
  }

  @Override
  public List<NodeHeartbeat> listNodeHeartbeats() {
    List<NodeHeartbeat> out = new ArrayList<>();
    RedisClusterCommands<String, String> r = sync();
    for (String node : r.smembers(RedisKeys.NODES)) {
      var nodeId = NodeId.parse(node);
      String value = r.get(RedisKeys.nodeHeartbeat(nodeId));
      if (value != null) {
        out.add(new NodeHeartbeat(nodeId, Instant.ofEpochMilli(Long.parseLong(value))));
      }
    }
    return out;
  }

  @Override
  public long deleteNodeHeartbeatsOlderThan(Instant cutoff) {
    Objects.requireNonNull(cutoff, "cutoff");
    RedisClusterCommands<String, String> r = sync();
    long removed = 0L;
    for (String node : r.smembers(RedisKeys.NODES)) {
      var nodeId = NodeId.parse(node);
      String key = RedisKeys.nodeHeartbeat(nodeId);
      String value = r.get(key);
      if (value == null || !Instant.ofEpochMilli(Long.parseLong(value)).isAfter(cutoff)) {
        Long deleted = evalScript(
            DELETE_NODE_HEARTBEAT_IF_STALE,
            ScriptOutputType.INTEGER,
            new String[] {key, RedisKeys.NODES},
            value == null ? "" : value,
            node);
        removed += deleted == null ? 0L : deleted;
      }
    }
    return removed;
  }

  private String idleCounterAfter;

  @Override
  public synchronized long deleteIdleConcurrencyGroups(int max) {
    int limit = Math.clamp(max, 0, 100);
    if (limit == 0) return 0;
    var range = idleCounterAfter == null
        ? Range.<String>unbounded()
        : Range.from(
            Range.Boundary.excluding(idleCounterAfter), Range.Boundary.<String>unbounded());
    var counters =
        sync().zrangebylex(RedisKeys.CONCURRENCY_COUNTERS, range, Limit.create(0, limit));
    long removed = 0;
    for (var counter : counters) {
      String base = counter.substring(0, counter.length() - ":counters".length());
      Long deleted =
          evalScript(LuaScripts.cleanupConcurrency(), ScriptOutputType.INTEGER, new String[] {
            RedisKeys.CONCURRENCY_COUNTERS,
            counter,
            base + ":pending",
            base + ":workflows",
            base + ":workflow_counts"
          });
      if (deleted != null) removed += deleted;
      idleCounterAfter = counter;
    }
    if (counters.size() < limit) idleCounterAfter = null;
    return removed;
  }

  @Override
  public long deleteExpiredDedupKeys(Instant now, int max) {
    Objects.requireNonNull(now, "now");
    if (max <= 0) return 0L;
    RedisClusterCommands<String, String> r = sync();
    List<String> keys = r.zrangebyscore(
        RedisKeys.dedupExpiry(),
        Range.create(Double.NEGATIVE_INFINITY, (double) now.toEpochMilli()),
        Limit.create(0, max));
    long removed = 0L;
    for (String key : keys) {
      String jobId = r.hget(key, "job_id");
      boolean terminal = true;
      if (jobId != null) {
        String state = r.hget(RedisKeys.job(JobId.parse(jobId)), "state");
        terminal = state == null || isTerminal(JobState.valueOf(state));
      }
      if (terminal) {
        // Compare-and-delete: enqueue_if_absent can atomically replace
        // the record between this scan and the delete; an unconditional
        // DEL would remove the brand-new record and let a duplicate
        // enqueue through inside its TTL window.
        Long deleted = evalScript(
            LuaScripts.dedupDelete(),
            ScriptOutputType.INTEGER,
            new String[] {key, RedisKeys.dedupExpiry()},
            jobId == null ? "" : jobId);
        if (deleted != null && deleted == 1L) {
          removed++;
        }
      }
    }
    return removed;
  }

  @Override
  public List<Job> findByHandlerSignature(String handlerType, int max) {
    Objects.requireNonNull(handlerType, "handlerType");
    if (max <= 0) return List.of();
    List<String> ids = new ArrayList<>(sync().smembers(RedisKeys.byHandler(handlerType)));
    if (ids.size() > max) ids = ids.subList(0, max);
    return loadJobs(ids);
  }

  // ---------------------------------------------------------------- retention

  @Override
  public RetentionPage deleteFinishedPage(
      Instant cutoff, JobState state, int max, RetentionCursor after) {
    Objects.requireNonNull(cutoff, "cutoff");
    if (state != JobState.SUCCEEDED
        && state != JobState.FAILED
        && state != JobState.DELETED
        && state != JobState.QUARANTINED)
      throw new IllegalArgumentException("Retention requires a finished state");
    int limit = Math.clamp(max, 0, 100);
    if (limit == 0) return new RetentionPage(0, null);
    var r = sync();
    var position = after == null ? null : RetentionPosition.from(after);
    List<String> candidates = evalScript(
        LuaScripts.retentionCandidates(),
        ScriptOutputType.MULTI,
        new String[] {RedisKeys.byStateTime(state)},
        Long.toString(cutoff.toEpochMilli()),
        Integer.toString(limit),
        position == null ? "" : Long.toString(position.at().toEpochMilli()),
        position == null ? "" : position.id().toString());
    long removed = 0;
    RetentionPosition last = null;
    for (int index = 0; index < candidates.size(); index += 2) {
      var id = candidates.get(index);
      var jobId = JobId.parse(id);
      last = new RetentionPosition(
          Instant.ofEpochMilli((long) Double.parseDouble(candidates.get(index + 1))), jobId);
      var fields = r.hmget(
          RedisKeys.PREFIX + "job:" + id,
          state == JobState.FAILED
              ? new String[] {"state", "current_state_at", "handler_signature", "version", "body"}
              : new String[] {"state", "current_state_at", "handler_signature", "version"});
      if (!fields.getFirst().hasValue()
          || !state.name().equals(fields.getFirst().getValue())) continue;
      if (Long.parseLong(fields.get(1).getValue()) > cutoff.toEpochMilli()) continue;
      if (state == JobState.FAILED) {
        try {
          if (serializer
              .deserializeJob(fields.get(4).getValue())
              .failureDecision()
              .map(decision -> decision.willRetry())
              .orElse(true)) continue;
        } catch (SerializationException unreadable) {
          continue; // Preserve unknown failure outcomes, but advance the scan.
        }
      }
      Long deleted = evalScript(
          LuaScripts.retentionDelete(),
          ScriptOutputType.INTEGER,
          new String[] {
            RedisKeys.PREFIX + "job:" + id,
            RedisKeys.byStateTime(state),
            RedisKeys.COUNTS,
            RedisKeys.byHandler(fields.get(2).getValue()),
            RedisKeys.awaitingByParent(jobId)
          },
          id,
          state.name(),
          Long.toString(Instant.now().toEpochMilli()),
          fields.get(3).getValue(),
          Long.toString(cutoff.toEpochMilli()));
      if (deleted != null) removed += deleted;
    }
    return new RetentionPage(removed, candidates.size() == limit * 2 ? last.cursor() : null);
  }

  // ---------------------------------------------------------------- relationships & mutexes

  @Override
  public List<Job> findAwaitingByParent(JobId parentId, int max) {
    Objects.requireNonNull(parentId, "parentId");
    if (max <= 0) return List.of();
    // Per-parent SET maintained inside the insert / save / delete scripts:
    // the historical scan over the first max*4 entries of the global
    // AWAITING ZSET silently stranded successors once more than ~400 jobs
    // were AWAITING cluster-wide.
    RedisClusterCommands<String, String> r = sync();
    String indexKey = RedisKeys.awaitingByParent(parentId);
    var ids = new ArrayList<>(r.smembers(indexKey));
    // UUIDv7 string ordering is creation-time ordering — match the
    // relational backends' deterministic result order.
    Collections.sort(ids);
    List<Job> out = new ArrayList<>(Math.min(max, ids.size()));
    for (String id : ids) {
      if (out.size() >= max) break;
      String body = r.hget(RedisKeys.PREFIX + "job:" + id, "body");
      if (body == null) {
        // Self-heal a dangling index entry.
        r.srem(indexKey, id);
        continue;
      }
      Job j = serializer.deserializeJob(body);
      if (j.currentState() == JobState.AWAITING) {
        out.add(j);
      }
    }
    return out;
  }

  @Override
  public boolean tryAcquireMutex(String name, String holder, Duration leaseDuration) {
    Names.requireName("mutex", name);
    Objects.requireNonNull(holder, "holder");
    Mutexes.requirePositive(leaseDuration);
    String key = RedisKeys.userKey("mutex", name);
    long millis = leaseDuration.toMillis();
    // Acquire-or-refresh inside a single Lua script: a separate SET-NX +
    // GET + PEXPIRE has a microsecond race window where the key can
    // expire between the SET-NX failing and the PEXPIRE running, leaving
    // the caller believing it holds a mutex that no longer exists. The
    // Lua script removes that window.
    String reply = evalScript(
        LuaScripts.mutexAcquire(),
        ScriptOutputType.VALUE,
        new String[] {key},
        holder,
        Long.toString(millis));
    return "ACQUIRED".equals(reply) || "REFRESHED".equals(reply);
  }

  @Override
  public boolean replaceJob(JobId id, long expectedVersion, JobReplacement replacement) {
    Objects.requireNonNull(id, "id");
    Objects.requireNonNull(replacement, "replacement");
    RedisClusterCommands<String, String> r = sync();
    Map<String, String> hash = r.hgetall(RedisKeys.job(id));
    if (hash == null || hash.isEmpty()) return false;
    JobState state;
    try {
      state = JobState.valueOf(hash.get("state"));
    } catch (IllegalArgumentException | NullPointerException e) {
      return false;
    }
    if (state != JobState.ENQUEUED && state != JobState.SCHEDULED && state != JobState.AWAITING) {
      return false;
    }
    long currentVersion = Long.parseLong(hash.get("version"));
    if (currentVersion != expectedVersion) {
      throw new StaleJobException(id, expectedVersion);
    }
    String oldHandler = hash.get("handler_signature");
    String oldQueue = hash.get("queue");
    String oldConcurrencyKey = blankToNull(hash.get("concurrency_key"));
    String oldConcurrencyMode = blankToNull(hash.get("concurrency_mode"));

    Job current = serializer.deserializeJob(hash.get("body"));
    Job replaced = JobReplacements.apply(current, replacement);
    Names.requireName("queue", replaced.queue());
    long nextVersion = currentVersion + 1;
    JobSnapshot snap = withVersion(replaced, nextVersion);
    // Serialize BEFORE the eval call so an oversize replacement throws without
    // mutating anything in Redis.
    String newBody = serializer.serializeJob(snap, capabilities);
    Instant stateAt = lastTransitionTime(snap, state);
    String newActive = activeKeyFor(state, snap.queue(), snap.ownerNodeId());
    String oldActive = activeKeyFor(state, oldQueue, snap.ownerNodeId());
    double newScore = activeScoreFor(snap, stateAt);

    var keys = new String[] {
      RedisKeys.job(id),
      optionalKey(newActive),
      optionalKey(oldActive),
      RedisKeys.byStateTime(state),
      concurrencyPendingKey(oldConcurrencyKey),
      concurrencyPendingKey(snap),
      RedisKeys.byHandler(oldHandler),
      RedisKeys.byHandler(snap.spec().handlerType()),
      RedisKeys.QUEUES,
      RedisKeys.queueKeys(oldQueue),
      RedisKeys.queueKeys(snap.queue()),
      RedisKeys.queueUnkeyed(oldQueue),
      RedisKeys.queueUnkeyed(snap.queue()),
      pendingRootKey(snap),
      RedisKeys.queueEnqueuedAt(oldQueue),
      RedisKeys.queueEnqueuedAt(snap.queue())
    };
    var args = new String[] {
      id.toString(),
      Long.toString(expectedVersion),
      Long.toString(nextVersion),
      newBody,
      snap.queue(),
      Integer.toString(snap.priority()),
      snap.spec().handlerType(),
      snap.scheduledFor() == null ? "" : Long.toString(snap.scheduledFor().toEpochMilli()),
      Long.toString(stateAt.toEpochMilli()),
      Double.toString(newScore),
      snap.workflowRootId().toString(),
      snap.concurrencyKey() == null ? "" : snap.concurrencyKey(),
      snap.concurrencyMode() == null ? "" : snap.concurrencyMode().name(),
      concurrencyPendingMember(oldConcurrencyMode, id),
      concurrencyPendingMember(snap),
      Long.toString(toEpochMicros(stateAt))
    };
    String reply;
    try {
      reply = evalScript(LuaScripts.replaceJob(), ScriptOutputType.VALUE, keys, args);
    } catch (RuntimeException e) {
      throw translateCapacity(e);
    }
    if ("STALE".equals(reply)) throw new StaleJobException(id, expectedVersion);
    return "OK".equals(reply);
  }

  @Override
  public void releaseMutex(String name, String holder) {
    Names.requireName("mutex", name);
    Objects.requireNonNull(holder, "holder");
    String key = RedisKeys.userKey("mutex", name);
    // Compare-and-delete via Lua so we don't race a new acquirer.
    evalScript(
        "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end",
        ScriptOutputType.INTEGER,
        new String[] {key},
        holder);
  }

  // ---------------------------------------------------------------- cron tasks

  static final String CRON_TASKS_ORDERED = RedisKeys.PREFIX + "cron_tasks:ordered";
  static final String CRON_TASKS_INDEX = RedisKeys.PREFIX + "cron_tasks";
  private static final String CRON_TASK_NAMESPACES = RedisKeys.PREFIX + "cron_task_namespaces";

  @Override
  public void upsertCronTask(CronTask task) {
    Objects.requireNonNull(task, "task");
    Names.requireName("cronTask", task.name());
    Names.requireName("queue", task.queue());
    String kind;
    String value;
    var trigger = task.trigger();
    if (trigger instanceof CronTask.Trigger.CronExpr ce) {
      kind = "CRON";
      value = ce.expression().expression();
    } else if (trigger instanceof CronTask.Trigger.Interval iv) {
      kind = "INTERVAL";
      value = iv.interval().toString();
    } else {
      throw new IllegalStateException("Unknown trigger: " + trigger);
    }
    Map<String, String> fields = new LinkedHashMap<>();
    fields.put("trigger_kind", kind);
    fields.put("trigger_value", value);
    fields.put("handler_signature", task.handlerType());
    fields.put("payload_type_tag", task.payloadArgument().typeTag());
    fields.put("payload_serialized", task.payloadArgument().serialized());
    fields.put("queue", task.queue());
    fields.put("priority", Integer.toString(task.priority()));
    if (task.timeout() != null) {
      fields.put("timeout_seconds", Long.toString(task.timeout().toSeconds()));
    }
    if (task.maxAttempts() != null) {
      fields.put("max_attempts", Integer.toString(task.maxAttempts()));
    }
    fields.put("exclusive", Boolean.toString(task.exclusive()));
    fields.put("missed_run_policy", task.missedRunPolicy().name());
    fields.put("time_zone", task.zone().getId());
    fields.put("enabled", Boolean.toString(task.enabled()));
    var argv = new ArrayList<String>(fields.size() * 2);
    fields.forEach((k, v) -> {
      argv.add(k);
      argv.add(v);
    });
    argv.addFirst(task.name());
    try {
      // DEL + HSET in one atomic script (overwrite semantics) so an
      // optional field cleared by a re-upsert — the timeout — does not
      // linger from the previous definition.
      evalScript(
          """
                    redis.call('DEL', KEYS[1])
                    redis.call('HSET', KEYS[1], unpack(ARGV, 2))
                    redis.call('SADD', KEYS[2], ARGV[1])
                    redis.call('ZADD', KEYS[3], 0, ARGV[1])
                    redis.call('SETNX', KEYS[4], '2')
                    return 1
                    """,
          ScriptOutputType.INTEGER,
          new String[] {
            RedisKeys.userKey("cron_task", task.name()),
            CRON_TASKS_INDEX,
            CRON_TASKS_ORDERED,
            RedisStorageFormat.KEY
          },
          argv.toArray(String[]::new));
    } catch (RuntimeException e) {
      throw translateCapacity(e);
    }
  }

  @Override
  public Optional<CronTask> findCronTask(String name) {
    Names.requireName("cronTask", name);
    Map<String, String> hash = sync().hgetall(RedisKeys.userKey("cron_task", name));
    if (hash == null || hash.isEmpty()) return Optional.empty();
    return Optional.of(readCronTask(name, hash));
  }

  @Override
  public List<CronTask> listCronTasks() {
    List<CronTask> out = new ArrayList<>();
    for (String name : sync().smembers(CRON_TASKS_INDEX)) {
      findCronTask(name).ifPresent(out::add);
    }
    return out;
  }

  @Override
  public void deleteCronTask(String name) {
    Names.requireName("cronTask", name);
    RedisClusterCommands<String, String> r = sync();
    // Task hash first, state second, and that order is load-bearing: the
    // atomic nudge-accept script keys off the task hash existing, so a
    // nudge either loses the race (EXISTS == 0 -> UNKNOWN_TASK) or wins it
    // and has its state write removed by the DEL below. Swapping these two
    // lines would let an accepted nudge resurrect schedule state for a
    // deleted task.
    evalScript(
        """
        redis.call('DEL', KEYS[1], KEYS[2])
        redis.call('SREM', KEYS[3], ARGV[1])
        redis.call('ZREM', KEYS[4], ARGV[1])
        return 1
        """,
        ScriptOutputType.INTEGER,
        new String[] {
          RedisKeys.userKey("cron_task", name),
          RedisKeys.userKey("cron_task_state", name),
          CRON_TASKS_INDEX,
          CRON_TASKS_ORDERED
        },
        name);
    for (String namespace : r.smembers(CRON_TASK_NAMESPACES)) {
      r.srem(RedisKeys.cronTaskNamespace(namespace), name);
    }
  }

  @Override
  public void recordCronTaskOwnership(String namespace, String taskName) {
    Names.requireName("cronTaskNamespace", namespace);
    Names.requireName("cronTask", taskName);
    RedisClusterCommands<String, String> r = sync();
    try {
      r.sadd(CRON_TASK_NAMESPACES, namespace);
      r.sadd(RedisKeys.cronTaskNamespace(namespace), taskName);
    } catch (RuntimeException e) {
      throw translateCapacity(e);
    }
  }

  @Override
  public Set<String> listCronTaskNamesOwnedBy(String namespace) {
    Names.requireName("cronTaskNamespace", namespace);
    Set<String> names = sync().smembers(RedisKeys.cronTaskNamespace(namespace));
    return names == null ? Set.of() : Set.copyOf(names);
  }

  @Override
  public void upsertCronTaskState(CronTaskScheduleState state) {
    Objects.requireNonNull(state, "state");
    Names.requireName("cronTask", state.taskName());
    Map<String, String> fields = new LinkedHashMap<>();
    if (state.lastRunAt() != null)
      fields.put("last_run_at", Long.toString(state.lastRunAt().toEpochMilli()));
    if (state.lastRunJobId() != null)
      fields.put("last_run_job_id", state.lastRunJobId().toString());
    if (state.nextRunAt() != null)
      fields.put("next_run_at", Long.toString(state.nextRunAt().toEpochMilli()));
    if (state.inFlightJobId() != null)
      fields.put("in_flight_job_id", state.inFlightJobId().toString());
    if (state.timingFingerprint() != null)
      fields.put("timing_fingerprint", state.timingFingerprint());
    String key = RedisKeys.userKey("cron_task_state", state.taskName());
    // DEL (overwrite semantics so cleared fields clear) + HSET must be ONE
    // atomic script: a crash or failover between two separate commands would
    // leave the state hash wiped, and the materializer reads a null nextRunAt
    // and silently dormants the recurring task until the next re-registration.
    // The nudge cells are deliberately carried across the overwrite: a blanket
    // state upsert must never clobber a nudge accepted concurrently — only
    // requestCronNudge / clearCronNudge write those fields.
    var argv = new ArrayList<String>(fields.size() * 2);
    fields.forEach((k, v) -> {
      argv.add(k);
      argv.add(v);
    });
    try {
      evalScript("""
                    local nudge = redis.call('HGET', KEYS[1], 'nudge_requested_at')
                    local revision = redis.call('HGET', KEYS[1], 'nudge_revision')
                    redis.call('DEL', KEYS[1])
                    if #ARGV > 0 then
                        redis.call('HSET', KEYS[1], unpack(ARGV))
                    end
                    if nudge then
                        redis.call('HSET', KEYS[1], 'nudge_requested_at', nudge)
                    end
                    if revision then
                        redis.call('HSET', KEYS[1], 'nudge_revision', revision)
                    end
                    return 1
                    """, ScriptOutputType.INTEGER, new String[] {key}, argv.toArray(String[]::new));
    } catch (RuntimeException e) {
      throw translateCapacity(e);
    }
  }

  @Override
  public Optional<CronTaskScheduleState> findCronTaskState(String name) {
    Names.requireName("cronTask", name);
    Map<String, String> hash = sync().hgetall(RedisKeys.userKey("cron_task_state", name));
    // No recorded schedule state -> empty, matching the relational backends
    // (which return empty when no state row exists). Previously Redis
    // fabricated a present-but-all-null state when the task existed, diverging
    // from Postgres/in-memory.
    if (hash == null || hash.isEmpty()) return Optional.empty();
    return Optional.of(new CronTaskScheduleState(
        name,
        hash.containsKey("last_run_at")
            ? Instant.ofEpochMilli(Long.parseLong(hash.get("last_run_at")))
            : null,
        hash.containsKey("last_run_job_id") ? UUID.fromString(hash.get("last_run_job_id")) : null,
        hash.containsKey("next_run_at")
            ? Instant.ofEpochMilli(Long.parseLong(hash.get("next_run_at")))
            : null,
        hash.containsKey("in_flight_job_id") ? UUID.fromString(hash.get("in_flight_job_id")) : null,
        hash.get("timing_fingerprint"),
        hash.containsKey("nudge_requested_at")
            ? Instant.ofEpochMilli(Long.parseLong(hash.get("nudge_requested_at")))
            : null,
        hash.containsKey("nudge_revision") ? Long.valueOf(hash.get("nudge_revision")) : null));
  }

  @Override
  public NudgeOutcome requestCronNudge(String taskName, Instant requestedAt) {
    Names.requireName("cronTask", taskName);
    Objects.requireNonNull(requestedAt, "requestedAt");
    // One atomic script over the task hash and the state hash (same
    // cluster slot): the existence + enabled check and the nudge write
    // cannot race a concurrent deleteCronTask, so a nudge can never
    // resurrect schedule state for a removed task. HINCRBY generates the
    // strictly monotonic revision that compare-and-clear uses as its
    // collision-free identity while this task's state hash exists. The
    // script always returns a string, hence ScriptOutputType.VALUE.
    try {
      String outcome = evalScript(
          """
                    if redis.call('EXISTS', KEYS[1]) == 0 then
                        return 'UNKNOWN'
                    end
                    if redis.call('HGET', KEYS[1], 'enabled') ~= 'true' then
                        return 'DISABLED'
                    end
                    redis.call('HINCRBY', KEYS[2], 'nudge_revision', 1)
                    redis.call('HSET', KEYS[2], 'nudge_requested_at', ARGV[1])
                    return 'ACCEPTED'
                    """,
          ScriptOutputType.VALUE,
          new String[] {
            RedisKeys.userKey("cron_task", taskName), RedisKeys.userKey("cron_task_state", taskName)
          },
          Long.toString(requestedAt.toEpochMilli()));
      return switch (outcome) {
        case "ACCEPTED" -> NudgeOutcome.ACCEPTED;
        case "DISABLED" -> NudgeOutcome.DISABLED;
        default -> NudgeOutcome.UNKNOWN_TASK;
      };
    } catch (RuntimeException e) {
      throw translateCapacity(e);
    }
  }

  @Override
  public void clearCronNudge(String taskName, long observedRevision) {
    Names.requireName("cronTask", taskName);
    // Compare-and-clear in one script, on the REVISION: a nudge accepted
    // after the caller's read carries a strictly greater revision and
    // survives this clear. Only the pending flag is removed — the
    // revision field stays, so cleared identities are never reused.
    evalScript(
        """
                if redis.call('HGET', KEYS[1], 'nudge_revision') == ARGV[1] then
                    redis.call('HDEL', KEYS[1], 'nudge_requested_at')
                end
                return 1
                """,
        ScriptOutputType.INTEGER,
        new String[] {RedisKeys.userKey("cron_task_state", taskName)},
        Long.toString(observedRevision));
  }

  private CronTask readCronTask(String name, Map<String, String> hash) {
    String kind = hash.get("trigger_kind");
    String value = hash.get("trigger_value");
    CronTask.Trigger trigger;
    if ("CRON".equals(kind)) {
      trigger = new CronTask.Trigger.CronExpr(CronExpression.parse(value));
    } else {
      trigger = new CronTask.Trigger.Interval(Duration.parse(value));
    }
    return new CronTask(
        name,
        trigger,
        hash.get("handler_signature"),
        new JobArgument(hash.get("payload_type_tag"), hash.get("payload_serialized")),
        hash.get("queue"),
        Integer.parseInt(hash.get("priority")),
        hash.containsKey("timeout_seconds")
            ? Duration.ofSeconds(Long.parseLong(hash.get("timeout_seconds")))
            : null,
        hash.containsKey("max_attempts") ? Integer.valueOf(hash.get("max_attempts")) : null,
        Boolean.parseBoolean(hash.get("exclusive")),
        CronTask.MissedRunPolicy.valueOf(hash.get("missed_run_policy")),
        ZoneId.of(hash.get("time_zone")),
        Boolean.parseBoolean(hash.get("enabled")));
  }

  // ---------------------------------------------------------------- helpers

  private RedisClusterCommands<String, String> sync() {
    return commands;
  }

  private final ConcurrentHashMap<String, String> scriptShas = new ConcurrentHashMap<>();

  /**
   * Evaluate a Lua script via {@code EVALSHA},
   * shipping the multi-KB script body once instead of on every call. A
   * {@code NOSCRIPT} reply (replica promotion, {@code SCRIPT FLUSH})
   * repopulates the server-side cache with one full {@code EVAL}.
   */
  @SuppressWarnings("unchecked")
  private <T> T evalScript(String script, ScriptOutputType type, String[] keys, String... args) {
    RedisClusterCommands<String, String> r = sync();
    // SCRIPT LOAD on a Cluster connection fans out to nodes that can include
    // the failed primary. Compute the digest locally and populate only the
    // current key owner with EVAL when its script cache misses.
    String sha = scriptShas.computeIfAbsent(script, RedisJobStore::scriptDigest);
    try {
      return (T) r.evalsha(sha, type, keys, args);
    } catch (RedisCommandExecutionException e) {
      if (e.getMessage() != null && e.getMessage().contains("NOSCRIPT")) {
        return (T) r.eval(script, type, keys, args);
      }
      throw e;
    }
  }

  private static String scriptDigest(String script) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-1").digest(script.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("Java runtime does not provide SHA-1", impossible);
    }
  }

  private void validateRedisVersion() {
    if (safetyValidation.externallyValidated()) return;
    try {
      String info = commands.info("server");
      String version = info.lines()
          .filter(line -> line.startsWith("redis_version:"))
          .map(line -> line.substring("redis_version:".length()).trim())
          .findFirst()
          .orElse("");
      String[] parts = version.split("\\.");
      int major = parts.length >= 2 ? Integer.parseInt(parts[0]) : -1;
      int minor = parts.length >= 2 ? Integer.parseInt(parts[1]) : -1;
      if (major < 7 || (major == 7 && minor < 4)) {
        throw new JobEngineFatalException(
            "Threadmill requires Redis 7.4 or later; connected server reports " + version
                + ". Upgrade every data node before starting Threadmill.");
      }
    } catch (JobEngineFatalException fatal) {
      throw fatal;
    } catch (RuntimeException failure) {
      throw new JobEngineFatalException(
          "Could not verify the Redis version with INFO server. "
              + "Threadmill requires Redis 7.4 or later; use externallyValidatedMode() only after "
              + "verifying every data node's version and noeviction policy externally.",
          failure);
    }
  }

  private void validateRedisSafety() {
    if (!safetyValidation.requireNoEviction() || safetyValidation.externallyValidated()) {
      return;
    }
    try {
      Map<String, String> config = commands.configGet("maxmemory-policy");
      String policy = config == null ? null : config.get("maxmemory-policy");
      if (!"noeviction".equals(policy)) {
        throw new JobEngineFatalException(
            "Redis maxmemory-policy must be noeviction for Threadmill job-store "
                + "usage, but was "
                + policy
                + ". Eviction can delete coordinated job hashes, indexes, counts, leases, or heartbeats. "
                + "Use a no-eviction Redis or configure RedisSafetyValidation.externallyValidated() for "
                + "managed Redis where CONFIG GET is unavailable.");
      }
    } catch (JobEngineFatalException fatal) {
      throw fatal;
    } catch (RuntimeException e) {
      throw new JobEngineFatalException(
          "Could not verify Redis maxmemory-policy. Threadmill requires "
              + "noeviction for Redis-backed jobs; use RedisSafetyValidation.externallyValidated() only "
              + "after validating the managed Redis configuration externally.",
          e);
    }
  }

  private static RuntimeException translateCapacity(RuntimeException e) {
    if (isCapacityFailure(e)) {
      return new StoreCapacityExceededException(
          "Redis rejected a Threadmill write because maxmemory was reached", e);
    }
    return e;
  }

  private static boolean isCapacityFailure(Throwable t) {
    Throwable current = t;
    while (current != null) {
      if (current instanceof RedisCommandExecutionException) {
        String message = current.getMessage();
        if (message != null
            && (message.contains("OOM")
                || message.contains("maxmemory")
                || message.contains("command not allowed"))) {
          return true;
        }
      }
      current = current.getCause();
    }
    return false;
  }

  private static String awaitingParentKey(JobSnapshot snapshot) {
    return snapshot.relationship() == null
        ? RedisKeys.NO_KEY
        : RedisKeys.awaitingByParent(snapshot.relationship().parentId());
  }

  private List<Job> loadJobs(List<String> ids) {
    if (ids == null || ids.isEmpty()) return List.of();
    List<Job> out = new ArrayList<>(ids.size());
    for (int offset = 0; offset < ids.size(); offset += 500) {
      var reads = ids.subList(offset, Math.min(ids.size(), offset + 500)).stream()
          .map(id ->
              asyncCommands.hmget(RedisKeys.PREFIX + "job:" + id, "body", "owner_heartbeat_at"))
          .toList();
      awaitAll(reads);
      for (var read : reads) {
        var fields = resultOf(read);
        if (fields.getFirst().hasValue())
          out.add(readJobWithHeartbeat(
              fields.getFirst().getValue(),
              fields.get(1).hasValue() ? fields.get(1).getValue() : null));
      }
    }
    return out;
  }

  private JobSnapshot snapshotForInsert(
      RedisClusterCommands<String, String> r, Job job, long version) {
    if (job.version() > version) {
      throw new IllegalStateException(
          "Insert requires a new job; persisted version cannot be reset to " + version);
    }
    JobSnapshot s = withVersion(job, version);
    if (s.relationship() == null) {
      return s;
    }
    Map<String, String> parent = r.hgetall(RedisKeys.job(s.relationship().parentId()));
    if (parent == null || parent.isEmpty()) {
      return s;
    }
    String root = parent.get("workflow_root_id");
    String key = blankToNull(parent.get("concurrency_key"));
    String modeValue = blankToNull(parent.get("concurrency_mode"));
    return new JobSnapshot(
        s.id(),
        s.spec(),
        s.queue(),
        s.priority(),
        s.createdAt(),
        s.cronTaskName(),
        s.relationship(),
        root == null ? s.workflowRootId() : JobId.parse(root),
        key,
        modeValue == null ? null : ConcurrencyMode.valueOf(modeValue),
        s.stateHistory(),
        new HashMap<>(s.metadata()),
        s.log(),
        s.progress(),
        version,
        s.ownerNodeId(),
        s.ownerHeartbeatAt(),
        s.lastCheckinAt(),
        s.scheduledFor(),
        s.result(),
        s.attempts(),
        s.failureDecision(),
        s.executionRevision());
  }

  private static String concurrencyPendingKey(JobSnapshot snapshot) {
    return concurrencyPendingKey(snapshot.concurrencyKey());
  }

  private static String concurrencyPendingKey(String key) {
    return key == null ? RedisKeys.NO_KEY : RedisKeys.concurrencyPending(key);
  }

  private static String concurrencyCountersKey(String key) {
    return key == null ? RedisKeys.NO_KEY : RedisKeys.concurrencyCounters(key);
  }

  private static String concurrencyWorkflowsKey(String key) {
    return key == null ? RedisKeys.NO_KEY : RedisKeys.concurrencyWorkflows(key);
  }

  private static String concurrencyWorkflowCountsKey(String key) {
    return key == null ? RedisKeys.NO_KEY : RedisKeys.concurrencyWorkflowCounts(key);
  }

  private static String concurrencyPendingMember(JobSnapshot snapshot) {
    return snapshot.concurrencyMode() == null
        ? ""
        : RedisKeys.concurrencyPendingMember(snapshot.concurrencyMode(), snapshot.id());
  }

  /**
   * Per-root pending mirror key, or {@link RedisKeys#NO_KEY} for unkeyed jobs and for jobs
   * that are their own workflow root (standalone keyed jobs carry no mirror
   * entry — only workflow members need to be findable by root).
   */
  private static String pendingRootKey(String concurrencyKey, String workflowRootId, JobId id) {
    if (concurrencyKey == null || workflowRootId == null || workflowRootId.isEmpty()) {
      return RedisKeys.NO_KEY;
    }
    if (workflowRootId.equals(id.toString())) return RedisKeys.NO_KEY;
    return RedisKeys.concurrencyPendingRoot(concurrencyKey, workflowRootId);
  }

  private static String pendingRootKey(JobSnapshot snapshot) {
    return pendingRootKey(
        snapshot.concurrencyKey(),
        snapshot.workflowRootId() == null ? null : snapshot.workflowRootId().toString(),
        snapshot.id());
  }

  private static String concurrencyPendingMember(String mode, JobId id) {
    return mode == null
        ? ""
        : RedisKeys.concurrencyPendingMember(ConcurrencyMode.valueOf(mode), id);
  }

  private static String optionalKey(String key) {
    return key == null ? RedisKeys.NO_KEY : key;
  }

  private boolean tryClaimLock(RedisClusterCommands<String, String> r, String key, String token) {
    try {
      String reply = r.set(key, token, SetArgs.Builder.nx().px(30_000));
      return "OK".equals(reply);
    } catch (RuntimeException | Error failure) {
      // SET can commit before its reply times out or the caller is interrupted.
      // A token-checked release also covers that uncertain acquisition.
      releaseClaimLocksAfterFailure(r, List.of(new ClaimLock(key, token)), failure);
      throw failure;
    }
  }

  private static List<String> concurrencyClaimLockKeys(List<JobSnapshot> snapshots) {
    return snapshots.stream()
        .map(JobSnapshot::concurrencyKey)
        .filter(Objects::nonNull)
        .map(RedisKeys::concurrencyClaimLock)
        .distinct()
        .sorted()
        .toList();
  }

  private static List<String> claimLockKeys(List<ClaimLock> locks) {
    return locks.stream().map(ClaimLock::key).toList();
  }

  private String quarantineBody(String original, long version, Instant now) {
    try {
      var rejected = serializer.deserializeJob(original);
      rejected.transitionTo(
          JobState.QUARANTINED, now, "engine.claim-poison", "Cannot prepare processing state");
      return serializer.serializeJob(withVersion(rejected, version), capabilities);
    } catch (OversizedJobException | SerializationException unreadable) {
      // Preserve raw evidence when no valid bounded envelope can be written.
      return null;
    }
  }

  /**
   * Move an ENQUEUED job with an unreadable body out of the claim path without
   * deserializing it: flip the hash state to QUARANTINED, drop it from the queue
   * and ENQUEUED indexes, add it to the QUARANTINED index, and fix the counts —
   * all atomically. Version-guarded so a concurrent change is a no-op.
   */
  private void quarantineUnreadable(
      RedisClusterCommands<String, String> r,
      JobId id,
      String queue,
      String expectedVersion,
      Instant now,
      Map<String, String> hash) {
    // The body is unreadable, but the scalar hash fields still carry the
    // concurrency identity — QUARANTINED is terminal, so the job must
    // leave the pending order and the workflow member population, and
    // release its share of an active workflow hold. Without this a
    // corrupt keyed job wedges its KEY forever instead of its queue
    // (the has_earlier_pending check would see the dangling member).
    String concurrencyKey = emptyToNull(hash.get("concurrency_key"));
    String concurrencyMode = emptyToNull(hash.get("concurrency_mode"));
    String workflowRootId = emptyToNull(hash.get("workflow_root_id"));
    evalScript(
        LuaScripts.quarantineUnreadable(),
        ScriptOutputType.INTEGER,
        new String[] {
          RedisKeys.job(id),
          RedisKeys.queue(queue),
          RedisKeys.byStateTime(JobState.ENQUEUED),
          RedisKeys.byStateTime(JobState.QUARANTINED),
          RedisKeys.COUNTS,
          concurrencyPendingKey(concurrencyKey),
          concurrencyWorkflowsKey(concurrencyKey),
          concurrencyWorkflowCountsKey(concurrencyKey),
          concurrencyCountersKey(concurrencyKey),
          RedisKeys.queueKeys(queue),
          RedisKeys.queueUnkeyed(queue),
          pendingRootKey(concurrencyKey, workflowRootId, id),
          RedisKeys.queueEnqueuedAt(queue)
        },
        id.toString(),
        Long.toString(now.toEpochMilli()),
        expectedVersion,
        concurrencyMode == null ? "" : concurrencyPendingMember(concurrencyMode, id),
        workflowRootId == null ? "" : workflowRootId,
        concurrencyMode == null ? "" : concurrencyMode,
        concurrencyKey == null ? "" : concurrencyKey,
        Objects.requireNonNullElse(
            quarantineBody(hash.get("body"), Long.parseLong(expectedVersion) + 1, now), ""));
  }

  private static String emptyToNull(String s) {
    return (s == null || s.isEmpty()) ? null : s;
  }

  private List<ClaimLock> acquireClaimLocks(
      RedisClusterCommands<String, String> r, List<String> keys) {
    if (keys.isEmpty()) {
      return List.of();
    }
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (true) {
      var acquired = new ArrayList<ClaimLock>(keys.size());
      boolean complete = true;
      try {
        for (String key : keys) {
          String token = UUID.randomUUID().toString();
          if (tryClaimLock(r, key, token)) {
            acquired.add(new ClaimLock(key, token));
          } else {
            complete = false;
            break;
          }
        }
      } catch (RuntimeException | Error failure) {
        releaseClaimLocksAfterFailure(r, acquired, failure);
        throw failure;
      }
      if (complete) {
        return List.copyOf(acquired);
      }
      releaseClaimLocks(r, acquired);
      if (System.nanoTime() >= deadline) {
        throw new IllegalStateException("Timed out waiting for concurrency claim lock");
      }
      LockSupport.parkNanos(Duration.ofMillis(2).toNanos());
    }
  }

  private void releaseClaimLocksAfterFailure(
      RedisClusterCommands<String, String> r, List<ClaimLock> locks, Throwable failure) {
    FatalErrors.rethrowIfFatal(failure);
    try {
      releaseClaimLocks(r, locks);
    } catch (RuntimeException | Error cleanup) {
      FatalErrors.rethrowIfFatal(cleanup);
      if (cleanup != failure) failure.addSuppressed(cleanup);
    }
  }

  private void releaseClaimLocks(RedisClusterCommands<String, String> r, List<ClaimLock> locks) {
    Throwable failure = null;
    for (int i = locks.size() - 1; i >= 0; i--) {
      ClaimLock lock = locks.get(i);
      try {
        releaseClaimLock(r, lock.key(), lock.token());
      } catch (RuntimeException | Error cleanup) {
        FatalErrors.rethrowIfFatal(cleanup);
        if (failure == null) failure = cleanup;
        else if (failure != cleanup) failure.addSuppressed(cleanup);
      }
    }
    if (failure instanceof RuntimeException runtime) throw runtime;
    if (failure instanceof Error error) throw error;
  }

  private void releaseClaimLock(RedisClusterCommands<String, String> r, String key, String token) {
    // Lettuce's synchronous wait fails immediately on an interrupted thread.
    // Let the bounded cleanup complete, then preserve the caller's cancellation.
    boolean interrupted = Thread.interrupted();
    try {
      evalScript(
          "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end",
          ScriptOutputType.INTEGER,
          new String[] {key},
          token);
    } finally {
      if (interrupted) Thread.currentThread().interrupt();
    }
  }

  private List<Map<String, String>> hashesForStates(
      RedisClusterCommands<String, String> r, JobState... states) {
    List<Map<String, String>> out = new ArrayList<>();
    for (JobState state : states) {
      List<String> ids = r.zrange(RedisKeys.byStateTime(state), 0, -1);
      if (ids == null) continue;
      for (String id : ids) {
        Map<String, String> hash = r.hgetall(RedisKeys.job(JobId.parse(id)));
        if (hash != null && !hash.isEmpty()) {
          var copy = new HashMap<>(hash);
          copy.put("id", id);
          out.add(copy);
        }
      }
    }
    return out;
  }

  private static String activeKeyFor(JobState state, String queue, NodeId ownerNode) {
    return switch (state) {
      case ENQUEUED -> RedisKeys.queue(queue);
      case SCHEDULED -> RedisKeys.SCHEDULED;
      case AWAITING -> RedisKeys.AWAITING;
      case PROCESSING -> RedisKeys.PROCESSING_ALL;
      case PROCESSED, SUCCEEDED, FAILED, DELETED, QUARANTINED -> null;
    };
  }

  private static double activeScoreFor(JobSnapshot s, Instant stateAt) {
    return switch (s.currentState()) {
      // The score orders priority exactly across the full int range. Redis
      // breaks equal-score ties lexicographically by the UUID member, matching
      // every other backend's `ORDER BY priority DESC, id` directly. Retries
      // therefore keep their original position without encoding time in a
      // finite-width floating-point score.
      case ENQUEUED -> RedisKeys.queueScore(s.priority());
      case SCHEDULED ->
        s.scheduledFor() == null
            ? stateAt.toEpochMilli()
            : (double) s.scheduledFor().toEpochMilli();
      case AWAITING -> (double) stateAt.toEpochMilli();
      case PROCESSING ->
        (double)
            (s.ownerHeartbeatAt() == null
                ? stateAt.toEpochMilli()
                : s.ownerHeartbeatAt().toEpochMilli());
      case PROCESSED, SUCCEEDED, FAILED, DELETED, QUARANTINED -> 0d;
    };
  }

  private static Instant lastTransitionTime(JobSnapshot snapshot, JobState state) {
    List<JobStateEntry> history = snapshot.stateHistory();
    for (int i = history.size() - 1; i >= 0; i--) {
      if (history.get(i).state() == state) return history.get(i).at();
    }
    return snapshot.createdAt();
  }

  private static long toEpochMicros(Instant instant) {
    return instant.getEpochSecond() * 1_000_000L + instant.getNano() / 1_000L;
  }

  private static JobSnapshot withVersion(Job job, long version) {
    JobSnapshot s = job.snapshot();
    return new JobSnapshot(
        s.id(),
        s.spec(),
        s.queue(),
        s.priority(),
        s.createdAt(),
        s.cronTaskName(),
        s.relationship(),
        s.workflowRootId(),
        s.concurrencyKey(),
        s.concurrencyMode(),
        s.stateHistory(),
        new HashMap<>(s.metadata()),
        s.log(),
        s.progress(),
        version,
        s.ownerNodeId(),
        s.ownerHeartbeatAt(),
        s.lastCheckinAt(),
        s.scheduledFor(),
        s.result(),
        s.attempts(),
        s.failureDecision(),
        s.executionRevision());
  }

  private static boolean isTerminal(JobState state) {
    return switch (state) {
      case SUCCEEDED, FAILED, DELETED, QUARANTINED -> true;
      case AWAITING, SCHEDULED, ENQUEUED, PROCESSING, PROCESSED -> false;
    };
  }

  private static String blankToNull(String value) {
    return value == null || value.isBlank() ? null : value;
  }

  @SuppressWarnings("unused")
  private static List<String> ensureList(Object o) {
    if (o == null) return Collections.emptyList();
    if (o instanceof List<?> l) {
      List<String> out = new ArrayList<>(l.size());
      for (Object e : l) out.add(String.valueOf(e));
      return out;
    }
    throw new IllegalStateException("expected list, got " + o.getClass());
  }

  @SuppressWarnings("unused")
  private static String requireNonEmpty(String s) {
    if (s == null || s.isEmpty()) throw new IllegalStateException("expected non-empty value");
    return s;
  }

  @SuppressWarnings("unused")
  private static ZAddArgs xx() {
    return ZAddArgs.Builder.xx();
  }
}
