package com.hemju.threadmill.core.serialization;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.hemju.threadmill.core.ConcurrencyMode;
import com.hemju.threadmill.core.FailureDecision;
import com.hemju.threadmill.core.Job;
import com.hemju.threadmill.core.JobId;
import com.hemju.threadmill.core.JobLog;
import com.hemju.threadmill.core.JobRelationship;
import com.hemju.threadmill.core.JobResult;
import com.hemju.threadmill.core.JobState;
import com.hemju.threadmill.core.NodeId;
import com.hemju.threadmill.core.OversizedJobException;
import com.hemju.threadmill.core.handler.JobPayload;
import com.hemju.threadmill.core.spec.JobArgument;
import com.hemju.threadmill.core.spec.JobSpec;
import com.hemju.threadmill.core.store.JobStoreCapabilities;

class JsonJobSerializerTest {

  private final JsonJobSerializer serializer = new JsonJobSerializer();

  @Test
  void lifecycleCompactionNeverDiscardsExecutionPolicyToMakeAnOversizedJobFit() {
    var caps = new JobStoreCapabilities(2048, 8192, 8192, 100, true, true, true, true, 8192, 100);
    var job = Job.builder()
        .spec(JobSpec.of("example.Handler"))
        .metadata("threadmill.retry.maxAttempts", "7")
        .metadata("threadmill.requiredTags", "x".repeat(2048))
        .build();
    job.transitionTo(JobState.PROCESSING, Instant.now(), "engine.claim", null);
    job.incrementAttempts();
    job.transitionTo(JobState.FAILED, Instant.now(), "engine.failure", null);
    assertThatThrownBy(() -> serializer.serializeJob(job.snapshot(), caps))
        .isInstanceOf(OversizedJobException.class);
  }

  @Test
  void boundedLifecycleSurvivesManyRetriesWithEscapedUnicodeDiagnostics() {
    var caps = JobStoreCapabilities.defaults();
    var job = Job.builder()
        .spec(JobSpec.of(
            "example.Handler",
            new JobArgument("example.Payload", "x".repeat((int) caps.maxInitialJobBytes() - 1024))))
        .metadata("threadmill.retry.maxAttempts", "300")
        .metadata("threadmill.timeoutSeconds", "60")
        .build();
    serializer.serializeJob(job.snapshot(), caps);
    for (int attempt = 0; attempt < 250; attempt++) {
      job.transitionTo(JobState.PROCESSING, Instant.now(), "engine.claim", null);
      job.incrementAttempts();
      job.assignOwner(NodeId.newId(), Instant.now());
      job.progress().update(0.5, "😀\"".repeat(20_000));
      job.transitionTo(JobState.FAILED, Instant.now(), "engine.exception", "😀\"".repeat(1000));
      job = serializer.deserializeJob(serializer.serializeJob(job.snapshot(), caps));
      job.transitionTo(JobState.SCHEDULED, Instant.now(), "engine.retry", null);
      job = serializer.deserializeJob(serializer.serializeJob(job.snapshot(), caps));
      job.transitionTo(JobState.ENQUEUED, Instant.now(), "engine.promote", null);
      job = serializer.deserializeJob(serializer.serializeJob(job.snapshot(), caps));
    }
    assertThat(job.attempts()).isEqualTo(250);
    assertThat(job.metadata().get("threadmill.retry.maxAttempts")).contains("300");
    assertThat(job.metadata().get("threadmill.timeoutSeconds")).contains("60");
    assertThat(job.spec().arguments().getFirst().serialized())
        .hasSize((int) caps.maxInitialJobBytes() - 1024);
  }

  @ParameterizedTest
  @ValueSource(longs = {64 * 1024, 1024 * 1024, 8 * 1024 * 1024})
  void aConfiguredMaximumAdmitsANewJobUpToItsInitialBudgetAndNoFurther(long maxBytes) {
    var caps = JobStoreCapabilities.defaults().withMaxSerializedJobBytes(maxBytes);
    int room = payloadRoomAtInitialBudget(caps);

    var atBudget = newJobWithPayload("x".repeat(room));
    assertThat(utf8Length(serializer.serializeJob(atBudget.snapshot(), caps)))
        .isEqualTo(caps.maxInitialJobBytes());

    var overBudget = newJobWithPayload("x".repeat(room + 1));
    assertThatThrownBy(() -> serializer.serializeJob(overBudget.snapshot(), caps))
        .isInstanceOf(OversizedJobException.class)
        .hasMessageContaining("exceeds limit of " + caps.maxInitialJobBytes());
    assertThat(overBudget.version()).isZero();
  }

  @ParameterizedTest
  @ValueSource(longs = {64 * 1024, 8 * 1024 * 1024})
  void aJobFillingAConfiguredInitialBudgetSurvivesRetriesAndEveryTerminalOutcome(long maxBytes) {
    var caps = JobStoreCapabilities.defaults().withMaxSerializedJobBytes(maxBytes);
    String payload = "x".repeat(payloadRoomAtInitialBudget(caps));
    for (var outcome : List.of(JobState.SUCCEEDED, JobState.FAILED, JobState.QUARANTINED)) {
      var job = newJobWithPayload(payload);
      job = serializer.deserializeJob(serializer.serializeJob(job.snapshot(), caps));
      for (int retry = 0; retry < 10; retry++) {
        job = claimedRoundTrip(job, caps);
        job.transitionTo(JobState.FAILED, Instant.now(), "engine.exception", "😀\"".repeat(1000));
        job = serializer.deserializeJob(serializer.serializeJob(job.snapshot(), caps));
        job.transitionTo(JobState.SCHEDULED, Instant.now(), "engine.retry", null);
        job = serializer.deserializeJob(serializer.serializeJob(job.snapshot(), caps));
        job.transitionTo(JobState.ENQUEUED, Instant.now(), "engine.promote", null);
        job = serializer.deserializeJob(serializer.serializeJob(job.snapshot(), caps));
      }
      job = claimedRoundTrip(job, caps);
      job.progress().update(0.8, "😀\"".repeat(100_000));
      job.log().info("\"".repeat(300_000));
      job.metadata().put("large-diagnostic", "\"".repeat(300_000));
      job.setFailureDecision(FailureDecision.finalFailure());
      job.transitionTo(outcome, Instant.now(), "test.terminal", "😀\"".repeat(100_000));

      var persisted = serializer.deserializeJob(serializer.serializeJob(job.snapshot(), caps));

      assertThat(persisted.currentState()).isEqualTo(outcome);
      assertThat(persisted.attempts()).isEqualTo(11);
      assertThat(persisted.failureDecision()).contains(FailureDecision.finalFailure());
      assertThat(persisted.spec().arguments().getFirst().serialized()).isEqualTo(payload);
    }
  }

  private Job claimedRoundTrip(Job job, JobStoreCapabilities caps) {
    job.transitionTo(JobState.PROCESSING, Instant.now(), "engine.claim", null);
    job.incrementAttempts();
    job.assignOwner(NodeId.newId(), Instant.now());
    return serializer.deserializeJob(serializer.serializeJob(job.snapshot(), caps));
  }

  /** ASCII payload length that makes a new job serialize to exactly its initial budget. */
  private int payloadRoomAtInitialBudget(JobStoreCapabilities caps) {
    int envelope = utf8Length(serializer.serializeJob(newJobWithPayload("").snapshot(), caps));
    return Math.toIntExact(caps.maxInitialJobBytes() - envelope);
  }

  // A fixed id and creation time keep the envelope length identical across jobs.
  private static final JobId FIXED_ID = JobId.newId();
  private static final Instant FIXED_CREATED_AT = Instant.parse("2026-01-01T00:00:00.123456789Z");

  private static Job newJobWithPayload(String payload) {
    return Job.builder()
        .id(FIXED_ID)
        .createdAt(FIXED_CREATED_AT)
        .spec(JobSpec.of("example.Handler", new JobArgument("example.Payload", payload)))
        .build();
  }

  private static int utf8Length(String wire) {
    return wire.getBytes(StandardCharsets.UTF_8).length;
  }

  @Test
  void jobRoundTripsAllCoreFields() {
    Job j = Job.builder()
        .spec(JobSpec.of("com.example.H", new JobArgument("java.lang.Long", "42")))
        .queue("high")
        .priority(3)
        .relationship(new JobRelationship(JobId.newId(), JobRelationship.Kind.WORKFLOW_STEP))
        .concurrencyKey("project:42")
        .concurrencyMode(ConcurrencyMode.EXCLUSIVE)
        .cronTaskName("nightly-report")
        .metadata("trace", "abc")
        .build();
    j.log().info("hello");
    j.progress().update(0.25, "quarter");
    j.assignOwner(NodeId.newId(), Instant.parse("2026-01-01T00:00:00Z"));
    j.setResult(new JobResult("java.lang.String", "\"ok\""));

    String wire = serializer.serializeJob(j.snapshot(), 1_000_000);
    Job loaded = serializer.deserializeJob(wire);

    assertThat(loaded.id()).isEqualTo(j.id());
    assertThat(loaded.spec().handlerType()).isEqualTo("com.example.H");
    assertThat(loaded.spec().arguments()).containsExactly(new JobArgument("java.lang.Long", "42"));
    assertThat(loaded.queue()).isEqualTo("high");
    assertThat(loaded.priority()).isEqualTo(3);
    assertThat(loaded.relationship()).isPresent();
    assertThat(loaded.workflowRootId()).isEqualTo(j.workflowRootId());
    assertThat(loaded.concurrencyKey()).contains("project:42");
    assertThat(loaded.concurrencyMode()).contains(ConcurrencyMode.EXCLUSIVE);
    assertThat(loaded.cronTaskName()).contains("nightly-report");
    assertThat(loaded.metadata().get("trace")).contains("abc");
    assertThat(loaded.log().snapshot()).hasSize(1);
    assertThat(loaded.log().snapshot().get(0).level()).isEqualTo(JobLog.Level.INFO);
    assertThat(loaded.progress().snapshot()).hasValueSatisfying(s -> {
      assertThat(s.fraction()).isEqualTo(0.25);
      assertThat(s.message()).isEqualTo("quarter");
    });
    assertThat(loaded.ownerNodeId()).isPresent();
    assertThat(loaded.result())
        .hasValueSatisfying(r -> assertThat(r.typeTag()).isEqualTo("java.lang.String"));
    assertThat(loaded.currentState()).isEqualTo(JobState.ENQUEUED);
  }

  @Test
  void ownerlessJobWithCheckinDoesNotFabricateOwnerHeartbeatOnRoundTrip() {
    Job j = Job.builder()
        .spec(JobSpec.of("com.example.H", new JobArgument("java.lang.Long", "42")))
        .build();
    long version = j.version();
    j.transitionTo(JobState.PROCESSING, Instant.now(), "test", null);
    j.assignOwner(NodeId.newId(), Instant.parse("2026-01-01T00:00:00Z"));
    j.checkIn(Instant.parse("2026-01-01T00:00:05Z"));
    j.transitionTo(JobState.FAILED, Instant.now(), "test", "boom");
    j.clearOwner();
    j.adoptVersion(version + 1);

    String wire = serializer.serializeJob(j.snapshot(), 1_000_000);
    Job loaded = serializer.deserializeJob(wire);

    assertThat(loaded.lastCheckinAt()).contains(Instant.parse("2026-01-01T00:00:05Z"));
    assertThat(loaded.ownerNodeId()).isEmpty();
    assertThat(loaded.ownerHeartbeatAt()).isEmpty();

    // serialize -> deserialize -> serialize must be idempotent.
    assertThat(serializer.serializeJob(loaded.snapshot(), 1_000_000)).isEqualTo(wire);
  }

  @Test
  void fourByteUnicodeRoundTripsExactly() {
    String exotic = "✈🚀𐀀𐀁𐀂😀";
    Job j = Job.builder()
        .spec(JobSpec.of("com.example.H", new JobArgument("java.lang.String", "\"\"")))
        .metadata("note", exotic)
        .build();
    j.log().info(exotic);
    String wire = serializer.serializeJob(j.snapshot(), 1_000_000);
    Job loaded = serializer.deserializeJob(wire);
    assertThat(loaded.metadata().get("note")).contains(exotic);
    assertThat(loaded.log().snapshot().get(0).message()).isEqualTo(exotic);
  }

  @Test
  void oversizedFailureMetadataDoesNotBlockSave() {
    // Audit §6.3 — a FAILED state-history entry carrying a 200KB exception
    // message must still serialize under the body-size cap. The serializer's
    // capabilities-aware overload truncates the FAILED message in place.
    Job j = Job.builder()
        .spec(JobSpec.of("com.example.H", new JobArgument("java.lang.String", "\"\"")))
        .build();
    String hugeMessage = "big-error: " + "x".repeat(200 * 1024);
    j.transitionTo(JobState.PROCESSING, Instant.now(), "engine.claim", null);
    j.transitionTo(JobState.FAILED, Instant.now(), "engine.exception", hugeMessage);

    var caps = new JobStoreCapabilities(
        64L * 1024L, // overall cap
        16 * 1024, // log cap
        32 * 1024, // failure-metadata cap
        100,
        true,
        true,
        true,
        true,
        16 * 1024,
        JobStoreCapabilities.DEFAULT_MAX_STATE_HISTORY_ENTRIES);
    String wire = serializer.serializeJob(j.snapshot(), caps);
    Job loaded = serializer.deserializeJob(wire);

    // The truncated record preserves the leading fragment and the sentinel.
    assertThat(loaded.stateHistory())
        .anySatisfy(e -> assertThat(e.message()).startsWith("big-error:").contains("truncated"));
  }

  @Test
  void capFailureMessageNeverSplitsSurrogatePairsAndRespectsMaxBytes() {
    Job j = Job.builder()
        .spec(JobSpec.of("com.example.H", new JobArgument("java.lang.String", "\"\"")))
        .build();
    j.transitionTo(JobState.PROCESSING, Instant.now(), "engine.claim", null);
    j.transitionTo(
        JobState.FAILED, Instant.now(), "engine.exception", "é".repeat(2) + "💥".repeat(100));

    var caps = new JobStoreCapabilities(
        64L * 1024L, 16 * 1024, 64, 100, true, true, true, true, 16 * 1024, 200);
    var truncated = JsonJobSerializer.truncateForSerialization(j.snapshot(), caps);
    String message = truncated.stateHistory().stream()
        .filter(e -> e.state() == JobState.FAILED)
        .findFirst()
        .orElseThrow()
        .message();
    assertThat(message.getBytes(StandardCharsets.UTF_8).length).isLessThanOrEqualTo(64);
    assertNoLoneSurrogates(message);

    // A budget smaller than the sentinel suffix must still be respected.
    var tinyCaps = new JobStoreCapabilities(
        64L * 1024L, 16 * 1024, 10, 100, true, true, true, true, 16 * 1024, 200);
    String tinyMessage =
        JsonJobSerializer.truncateForSerialization(j.snapshot(), tinyCaps).stateHistory().stream()
            .filter(e -> e.state() == JobState.FAILED)
            .findFirst()
            .orElseThrow()
            .message();
    assertThat(tinyMessage.getBytes(StandardCharsets.UTF_8).length).isLessThanOrEqualTo(10);
    assertNoLoneSurrogates(tinyMessage);
  }

  private static void assertNoLoneSurrogates(String s) {
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (Character.isHighSurrogate(c)) {
        assertThat(i + 1 < s.length() && Character.isLowSurrogate(s.charAt(i + 1)))
            .as("high surrogate at %d must be followed by a low surrogate", i)
            .isTrue();
        i++;
      } else {
        assertThat(Character.isLowSurrogate(c))
            .as("unpaired low surrogate at %d", i)
            .isFalse();
      }
    }
  }

  @Test
  void malformedWireYieldsSerializationExceptionNotRawRuntimeExceptions() {
    assertThatThrownBy(() -> serializer.deserializeJob("[]"))
        .isInstanceOf(SerializationException.class);
    assertThatThrownBy(() -> serializer.deserializeJob("{}"))
        .isInstanceOf(SerializationException.class);
    assertThatThrownBy(() -> serializer.deserializeJob("{\"id\":\"not-a-uuid\"}"))
        .isInstanceOf(SerializationException.class);
  }

  @Test
  void hugeMetadataAndLongRetryHistoryStillFitTheTerminalSave() {
    Job j = Job.builder()
        .spec(JobSpec.of("com.example.H", new JobArgument("java.lang.String", "\"\"")))
        .metadata("threadmill.retry.maxAttempts", "5")
        .build();
    for (int i = 0; i < 200; i++) {
      j.metadata().put("user.bulk" + i, "x".repeat(2048));
    }
    for (int i = 0; i < 150; i++) {
      j.transitionTo(JobState.PROCESSING, Instant.now(), "engine.claim", null);
      j.transitionTo(
          JobState.FAILED, Instant.now(), "engine.exception", "attempt " + i + " failed");
      j.transitionTo(JobState.SCHEDULED, Instant.now(), "retry.backoff", null);
      j.transitionTo(JobState.ENQUEUED, Instant.now(), "engine.promote", null);
    }
    j.transitionTo(JobState.PROCESSING, Instant.now(), "engine.claim", null);
    j.transitionTo(JobState.FAILED, Instant.now(), "engine.exception", "final failure");

    var caps = new JobStoreCapabilities(
        64L * 1024L, 16 * 1024, 8 * 1024, 100, true, true, true, true, 16 * 1024, 200);
    String wire = serializer.serializeJob(j.snapshot(), caps);
    assertThat(wire.getBytes(StandardCharsets.UTF_8).length).isLessThanOrEqualTo(64 * 1024);

    Job loaded = serializer.deserializeJob(wire);
    // The creation entry and the terminal failure detail survive the elision.
    assertThat(loaded.stateHistory().getFirst().state()).isEqualTo(JobState.ENQUEUED);
    assertThat(loaded.currentState()).isEqualTo(JobState.FAILED);
    assertThat(loaded.stateHistory().getLast().message()).isEqualTo("final failure");
    assertThat(loaded.stateHistory())
        .hasSizeLessThanOrEqualTo(JobStoreCapabilities.DEFAULT_MAX_STATE_HISTORY_ENTRIES);
    // Engine metadata survives; bulk user metadata is dropped with markers.
    assertThat(loaded.metadata().get("threadmill.retry.maxAttempts")).contains("5");
    assertThat(loaded.metadata().get(JsonJobSerializer.TRUNCATED_METADATA_KEY)).isPresent();
    assertThat(loaded.metadata().get(JsonJobSerializer.TRUNCATED_STATE_HISTORY_KEY))
        .isPresent();
  }

  @Test
  void retryRescheduleWithOversizedMetadataIsElidedNotRejected() {
    // A handler grew its metadata past the cap, then failed. The FAILED save
    // elides to fit; the subsequent SCHEDULED reschedule (attempts > 0) must
    // also elide so the retry is not silently cancelled with an oversize throw.
    Job j = Job.builder()
        .spec(JobSpec.of("com.example.H", new JobArgument("java.lang.String", "\"\"")))
        .metadata("threadmill.retry.maxAttempts", "5")
        .build();
    for (int i = 0; i < 500; i++) {
      j.metadata().put("user.bulk" + i, "x".repeat(2048));
    }
    j.transitionTo(JobState.PROCESSING, Instant.now(), "engine.claim", null);
    j.incrementAttempts();
    j.transitionTo(JobState.FAILED, Instant.now(), "engine.exception", "boom");
    j.transitionTo(JobState.SCHEDULED, Instant.now(), "engine.retry-after-failure", "retry 2 of 5");

    var caps = new JobStoreCapabilities(
        64L * 1024L, 16 * 1024, 8 * 1024, 100, true, true, true, true, 16 * 1024, 200);
    String wire = serializer.serializeJob(j.snapshot(), caps);
    assertThat(wire.getBytes(StandardCharsets.UTF_8).length).isLessThanOrEqualTo(64 * 1024);

    Job loaded = serializer.deserializeJob(wire);
    assertThat(loaded.currentState()).isEqualTo(JobState.SCHEDULED);
    assertThat(loaded.metadata().get("threadmill.retry.maxAttempts")).contains("5");
    assertThat(loaded.metadata().get(JsonJobSerializer.TRUNCATED_METADATA_KEY)).isPresent();
  }

  @Test
  void initialScheduleWithOversizedMetadataStillRejectsLoudly() {
    // attempts == 0: an initial schedule keeps the §6 loud oversize rejection.
    Job j = Job.builder()
        .spec(JobSpec.of("com.example.H", new JobArgument("java.lang.String", "\"\"")))
        .initialState(JobState.SCHEDULED)
        .scheduledFor(Instant.now())
        .build();
    String chunk = "x".repeat(2048);
    for (int i = 0; i < 500; i++) j.metadata().put("k" + i, chunk);

    var caps = new JobStoreCapabilities(
        64L * 1024L, 16 * 1024, 8 * 1024, 100, true, true, true, true, 16 * 1024, 200);
    assertThatThrownBy(() -> serializer.serializeJob(j.snapshot(), caps))
        .isInstanceOf(OversizedJobException.class);
  }

  @Test
  void oversizeThrowsAndDoesNotMutateSnapshotSource() {
    Job j = Job.builder()
        .spec(JobSpec.of("com.example.H", new JobArgument("java.lang.String", "\"\"")))
        .build();
    String chunk = "x".repeat(2048);
    for (int i = 0; i < 500; i++) j.metadata().put("k" + i, chunk);

    long versionBefore = j.version();
    assertThatThrownBy(() -> serializer.serializeJob(j.snapshot(), 16 * 1024L))
        .isInstanceOf(OversizedJobException.class);
    assertThat(j.version()).isEqualTo(versionBefore);
  }

  static final AtomicBoolean GADGET_INITIALIZED = new AtomicBoolean();

  public static final class NotAPayloadGadget {
    static {
      GADGET_INITIALIZED.set(true);
    }
  }

  @Test
  void deserializeArgumentRejectsNonPayloadTypesWithoutRunningTheirInitializers() {
    assertThatThrownBy(() -> serializer.deserializeArgument(
            new JobArgument(NotAPayloadGadget.class.getName(), "{}")))
        .isInstanceOf(SerializationException.class)
        .hasMessageContaining("not a JobPayload");
    assertThat(GADGET_INITIALIZED).isFalse();
  }

  public static final class SamplePayload implements JobPayload {
    public String name;
    public int count;

    public SamplePayload() {}

    public SamplePayload(String name, int count) {
      this.name = name;
      this.count = count;
    }
  }

  @Test
  void payloadRoundTrips() {
    var original = new SamplePayload("widgets", 7);
    JobArgument arg = serializer.serializePayload(original);
    SamplePayload back = serializer.deserializePayload(arg, SamplePayload.class);
    assertThat(back.name).isEqualTo("widgets");
    assertThat(back.count).isEqualTo(7);
  }
}
