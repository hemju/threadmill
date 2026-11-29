package com.hemju.threadmill.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.SmartLifecycle;

import com.hemju.threadmill.core.engine.ProcessingNode;
import com.hemju.threadmill.core.engine.ProcessingNodeConfig;
import com.hemju.threadmill.core.engine.RemoteWakeChannel;
import com.hemju.threadmill.core.serialization.JsonJobSerializer;
import com.hemju.threadmill.core.store.JobStoreCapabilities;
import com.hemju.threadmill.store.memory.InMemoryJobStore;

class ThreadmillLifecycleBannerTest {

  private ProcessingNode node;

  @AfterEach
  void tearDown() {
    if (node != null) node.close();
  }

  @Test
  void startupBannerLogsStoreCapabilitiesAndLanes() {
    var store = new InMemoryJobStore();
    node = ProcessingNode.builder(store)
        .config(ProcessingNodeConfig.defaults())
        .lane("default", 4)
        .lane("system", 2)
        .build();

    String banner = ThreadmillLifecycle.renderBanner(node);

    assertThat(banner).contains("Threadmill engine started");
    assertThat(banner).contains(node.nodeId().toString());
    assertThat(banner).contains("In-Memory (volatile, single-JVM)");
    assertThat(banner).contains("capabilities: maxJob=");
    assertThat(banner).contains("6 across 2 lane(s)");
    assertThat(banner).contains("default x4");
    assertThat(banner).contains("system x2");
    assertThat(banner).contains("Polling      : poll=");
    assertThat(banner).contains("Maintenance  : poll=");
    assertThat(banner).contains("Master lease : ");
  }

  @Test
  void startupBannerShowsTheConfiguredMaximumAndTheInitialBudgetItLeaves() {
    var caps = JobStoreCapabilities.defaults().withMaxSerializedJobBytes(1024 * 1024);
    var store = new InMemoryJobStore(new JsonJobSerializer(), caps);
    node = ProcessingNode.builder(store).build();

    String banner = ThreadmillLifecycle.renderBanner(node);

    assertThat(banner)
        .contains("capabilities: maxJob=1048576B, maxInitialJob=1032192B, maxLog=65536B");
  }

  @Test
  void restartAfterStopFailsLoudlyInsteadOfClaimingStarted() {
    var store = new InMemoryJobStore();
    node = ProcessingNode.builder(store).build();
    var lifecycle = new ThreadmillLifecycle(node);

    lifecycle.start();
    assertThat(lifecycle.isRunning()).isTrue();
    lifecycle.stop();
    assertThat(lifecycle.isRunning()).isFalse();

    // A ProcessingNode cannot restart in place; the lifecycle must fail
    // loudly rather than log a "started" banner over a dead engine.
    assertThatThrownBy(lifecycle::start)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("cannot be restarted");
    assertThat(lifecycle.isRunning()).isFalse();
  }

  @Test
  void lifecycleUsesLatestPhaseAndOwnsRemoteWakeOrdering() {
    var store = new InMemoryJobStore();
    node = ProcessingNode.builder(store).build();
    var subscribedAfterNodeStart = new AtomicBoolean();
    var closedBeforeNodeStop = new AtomicBoolean();
    RemoteWakeChannel channel = new RemoteWakeChannel() {
      @Override
      public void publish(String queue) {}

      @Override
      public void start(java.util.function.Consumer<String> wakeSink) {
        subscribedAfterNodeStart.set(!store.listNodeHeartbeats().isEmpty());
      }

      @Override
      public void close() {
        closedBeforeNodeStop.set(!node.isStopped());
      }
    };
    var lifecycle = new ThreadmillLifecycle(node, ThreadmillRemoteWakeChannels.ofManaged(channel));

    assertThat(lifecycle.getPhase()).isEqualTo(SmartLifecycle.DEFAULT_PHASE);
    lifecycle.start();
    assertThat(subscribedAfterNodeStart).isTrue();
    lifecycle.stop();
    assertThat(closedBeforeNodeStop).isTrue();
  }

  @Test
  void bannerWorksWithDefaultSingleLaneNode() {
    var store = new InMemoryJobStore();
    node = ProcessingNode.builder(store).build();

    String banner = ThreadmillLifecycle.renderBanner(node);

    assertThat(banner).contains("Threadmill engine started");
    assertThat(banner).contains("In-Memory");
    assertThat(banner).contains("1 lane(s)");
  }
}
