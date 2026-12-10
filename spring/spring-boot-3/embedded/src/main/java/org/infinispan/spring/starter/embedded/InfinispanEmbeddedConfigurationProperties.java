package org.infinispan.spring.starter.embedded;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("infinispan.embedded")
public class InfinispanEmbeddedConfigurationProperties {
   public static final String DEFAULT_CLUSTER_NAME = "default-autoconfigure";

   /**
    * Enable embedded cache.
    */
   private boolean enabled = true;

   /**
    * Reactive mode
    */
   private boolean reactive = false;

   /**
    * The configuration file to use as a template for all caches created.
    */
   private String configXml = "";

   private String machineId = "";

   /**
    * The name of the cluster.
    */
   private String clusterName = DEFAULT_CLUSTER_NAME;

   /**
    * Health indicator configuration.
    */
   private final HealthProperties health = new HealthProperties();

   public String getConfigXml() {
      return configXml;
   }

   public void setConfigXml(String configXml) {
      this.configXml = configXml;
   }

   public String getMachineId() {
      return machineId;
   }

   public void setMachineId(String machineId) {
      this.machineId = machineId;
   }

   public String getClusterName() {
      return clusterName;
   }

   public void setClusterName(String clusterName) {
      this.clusterName = clusterName;
   }

   public boolean isEnabled() {
      return enabled;
   }

   public void setEnabled(boolean enabled) {
      this.enabled = enabled;
   }

   public void setReactive(boolean reactive) {
      this.reactive = reactive;
   }

   public boolean isReactive() {
      return reactive;
   }

   public HealthProperties getHealth() {
      return health;
   }

   /**
    * Configuration of the Actuator health indicator contributed by the embedded starter.
    * <p>
    * The indicator is switched off with the standard Actuator property, {@code management.health.infinispan.enabled},
    * rather than with a property of its own.
    * </p>
    */
   public static class HealthProperties {

      /**
       * The status to report while the cluster is rebalancing. Rebalancing clusters keep serving requests, so the
       * default keeps the application up and avoids a readiness probe flapping throughout a rolling upgrade.
       */
      private RebalancingStatus rebalancingStatus = RebalancingStatus.UP;

      /**
       * Cluster membership details.
       */
      private final MembershipProperties membership = new MembershipProperties();

      public RebalancingStatus getRebalancingStatus() {
         return rebalancingStatus;
      }

      public void setRebalancingStatus(RebalancingStatus rebalancingStatus) {
         this.rebalancingStatus = rebalancingStatus;
      }

      public MembershipProperties getMembership() {
         return membership;
      }
   }

   /**
    * Configuration of the cluster membership details of the health indicator.
    */
   public static class MembershipProperties {

      /**
       * Include the address and the version of every cluster member in the health details. The membership is
       * resolved from the local cluster view, so no cluster-wide request is performed.
       */
      private boolean enabled = true;

      /**
       * Include the physical addresses of every cluster member in the health details. Only a node knows its own
       * physical addresses, so resolving them for the whole membership needs the same cluster-wide request that
       * {@code GET /v2/cluster/members} performs. That request is not free and can time out while a member is
       * unreachable, which is why it is off by default and the rest of the membership stays local.
       */
      private boolean physicalAddresses = false;

      /**
       * How long to wait for the cluster-wide request that resolves the physical addresses of the members. A member
       * that does not answer within this timeout is reported without its physical addresses rather than failing the
       * health check, so that polling can never hang. Ignored unless {@code physical-addresses} is enabled.
       */
      private Duration timeout = Duration.ofSeconds(3);

      public boolean isEnabled() {
         return enabled;
      }

      public void setEnabled(boolean enabled) {
         this.enabled = enabled;
      }

      public boolean isPhysicalAddresses() {
         return physicalAddresses;
      }

      public void setPhysicalAddresses(boolean physicalAddresses) {
         this.physicalAddresses = physicalAddresses;
      }

      public Duration getTimeout() {
         return timeout;
      }

      public void setTimeout(Duration timeout) {
         this.timeout = timeout;
      }
   }

   /**
    * The health statuses that can be reported while the cluster is rebalancing.
    */
   public enum RebalancingStatus {
      UP,
      OUT_OF_SERVICE,
      DOWN
   }
}
