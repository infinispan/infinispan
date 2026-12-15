package test.org.infinispan.spring.starter.embedded.health;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;

import org.infinispan.commons.util.Version;
import org.infinispan.health.ClusterHealth;
import org.infinispan.health.HealthStatus;
import org.infinispan.lifecycle.ComponentStatus;
import org.infinispan.manager.CacheManagerInfo;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.remoting.transport.Address;
import org.infinispan.remoting.transport.NodeVersion;
import org.infinispan.spring.starter.embedded.InfinispanEmbeddedConfigurationProperties.HealthProperties;
import org.infinispan.spring.starter.embedded.health.InfinispanEmbeddedHealthIndicator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;

/**
 * Covers the states that a real Cache Manager cannot be driven into reliably from a test: members running different
 * versions, as during an in-place rolling upgrade, and cluster health or lifecycle states that only occur on failures
 * or transiently. Everything else is verified against real Cache Managers, see
 * {@link InfinispanEmbeddedHealthIndicatorTest} and {@link InfinispanEmbeddedHealthIndicatorClusteredTest}.
 */
public class InfinispanEmbeddedHealthIndicatorSimulatedStatesTest {

   private static final Address NODE_A = address("node-a", NodeVersion.INSTANCE);
   private static final Address OLD_NODE = address("old-node", NodeVersion.SIXTEEN);

   private EmbeddedCacheManager cacheManager;
   private CacheManagerInfo cacheManagerInfo;
   private ClusterHealth clusterHealth;

   @BeforeEach
   public void setUp() {
      cacheManager = mock(EmbeddedCacheManager.class);
      cacheManagerInfo = mock(CacheManagerInfo.class);
      clusterHealth = mock(ClusterHealth.class);
      org.infinispan.health.Health health = mock(org.infinispan.health.Health.class);

      when(cacheManager.getStatus()).thenReturn(ComponentStatus.RUNNING);
      when(cacheManager.getCacheManagerInfo()).thenReturn(cacheManagerInfo);
      when(cacheManager.getHealth()).thenReturn(health);
      when(cacheManager.getMembers()).thenReturn(List.of(NODE_A, OLD_NODE));
      when(cacheManager.cacheExists(anyString())).thenReturn(true);
      when(health.getClusterHealth()).thenReturn(clusterHealth);
      when(health.getCacheHealth()).thenReturn(List.of());
      when(clusterHealth.getHealthStatus()).thenReturn(HealthStatus.HEALTHY);

      when(cacheManagerInfo.getCacheManagerStatus()).thenReturn(ComponentStatus.RUNNING.toString());
      when(cacheManagerInfo.getClusterName()).thenReturn("health-cluster");
      when(cacheManagerInfo.getNodeAddress()).thenReturn("node-a");
      when(cacheManagerInfo.getNodeName()).thenReturn("node-a");
      when(cacheManagerInfo.getVersion()).thenReturn(Version.getVersion());
      when(cacheManagerInfo.getPhysicalAddressesRaw()).thenReturn(List.of("127.0.0.1:7800"));
      when(cacheManagerInfo.getPhysicalAddressesRaw(any())).thenReturn(List.of());
   }

   @Test
   public void testMixedVersionClusterIsAnInPlaceRollingUpgrade() {
      Health result = health();

      // The cluster keeps serving requests while the upgrade runs, so the status must not flap.
      assertThat(result.getStatus()).isEqualTo(Status.UP);
      assertThat(result.getDetails()).containsEntry("rolling_upgrade", true);
      assertThat(members(result))
            .extracting(member -> member.get("node_address"), member -> member.get("version"))
            .containsExactly(
                  tuple("node-a", NodeVersion.INSTANCE.toString()),
                  tuple("old-node", NodeVersion.SIXTEEN.toString()));
   }

   @Test
   public void testMemberWithoutAVersionIsNotAnInPlaceRollingUpgrade() {
      when(cacheManager.getMembers()).thenReturn(List.of(NODE_A, addressWithoutVersion("quiet-node")));

      Health result = health();

      // The version of one member is unknown, which is not evidence that the members run different versions.
      assertThat(result.getDetails()).containsEntry("rolling_upgrade", false);
      assertThat(members(result)).extracting(member -> member.get("version"))
            .containsExactly(NodeVersion.INSTANCE.toString(), "unknown");
   }

   @Test
   public void testClusterSizeAndMembershipDescribeTheSameView() {
      // CacheManagerInfo reads the transport again, so taking the size from there would let a view change in
      // between report a size that contradicts the members next to it.
      when(cacheManagerInfo.getClusterSize()).thenReturn(5);

      Health result = health();

      assertThat(result.getDetails()).containsEntry("cluster_size", 2);
      assertThat(members(result)).hasSize(2);
   }

   @ParameterizedTest
   @CsvSource({
         "HEALTHY_REBALANCING, UP",
         "INITIALIZING, OUT_OF_SERVICE",
         "DEGRADED, DOWN",
         "FAILED, DOWN"
   })
   public void testHealthStatusMapping(HealthStatus healthStatus, String expectedStatus) {
      when(clusterHealth.getHealthStatus()).thenReturn(healthStatus);

      Health result = health();

      assertThat(result.getStatus().getCode()).isEqualTo(expectedStatus);
      assertThat(result.getDetails()).containsEntry("cluster_health", healthStatus.name());
   }

   @Test
   public void testFailedCacheManagerIsDown() {
      when(cacheManager.getStatus()).thenReturn(ComponentStatus.FAILED);
      when(cacheManagerInfo.getCacheManagerStatus()).thenReturn(ComponentStatus.FAILED.toString());

      Health result = health();

      assertThat(result.getStatus()).isEqualTo(Status.DOWN);
      assertThat(result.getDetails()).doesNotContainKeys("cluster_health", "caches", "members", "rolling_upgrade");
   }

   @Test
   public void testFailureToReadTheHealthIsDown() {
      when(cacheManager.getHealth()).thenThrow(new IllegalStateException("cannot read the health"));

      Health result = health();

      assertThat(result.getStatus()).isEqualTo(Status.DOWN);
      assertThat(result.getDetails()).containsEntry("error",
            "java.lang.IllegalStateException: cannot read the health");
   }

   private Health health() {
      return new InfinispanEmbeddedHealthIndicator(cacheManager, new HealthProperties()).health();
   }

   @SuppressWarnings("unchecked")
   private static List<Map<String, Object>> members(Health health) {
      return (List<Map<String, Object>>) health.getDetails().get("members");
   }

   private static Address address(String name, NodeVersion version) {
      return Address.fromExtendedUUID(Address.randomUUID(name, version, null, null, null));
   }

   /**
    * An address that does not advertise a version, which is what an address unmarshalled without the version field
    * looks like.
    */
   private static Address addressWithoutVersion(String name) {
      var uuid = Address.randomUUID(name, null, null, null);
      return Address.protoFactory(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits(), null, null, null,
            null);
   }
}
