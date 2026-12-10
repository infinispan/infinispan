package org.infinispan.spring.starter.embedded.health;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.infinispan.health.CacheHealth;
import org.infinispan.health.HealthStatus;
import org.infinispan.lifecycle.ComponentStatus;
import org.infinispan.manager.CacheManagerInfo;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.remoting.transport.Address;
import org.infinispan.remoting.transport.NodeVersion;
import org.infinispan.spring.starter.embedded.InfinispanEmbeddedConfigurationProperties.HealthProperties;
import org.infinispan.spring.starter.embedded.InfinispanEmbeddedConfigurationProperties.MembershipProperties;
import org.infinispan.spring.starter.embedded.InfinispanEmbeddedConfigurationProperties.RebalancingStatus;
import org.infinispan.util.function.SerializableFunction;
import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.boot.health.contributor.Status;

/**
 * A {@link HealthIndicator} that reports the state of the embedded Cache Manager, the health of every cache it holds
 * and the version each cluster member runs.
 * <p>
 * The membership details mirror the shape of the {@code GET /v2/cluster/members} endpoint of the Infinispan server so
 * that tooling driving an in-place rolling upgrade can consume both deployment modes the same way. Unlike the server
 * endpoint, the addresses and the versions are resolved from the local cluster view rather than with a cluster-wide
 * request: every address advertises the version of the node it identifies, so polling this indicator issues no
 * remote invocation by default and cannot hang while members are unreachable.
 * </p>
 * <p>
 * The physical addresses of the other members are the exception, because only a node knows the addresses it listens
 * on. They are left out unless {@code infinispan.embedded.health.membership.physical-addresses} asks for them, and
 * resolving them then costs the same cluster-wide request the server endpoint performs, bounded by a timeout.
 * </p>
 *
 * @since 16.4
 */
public class InfinispanEmbeddedHealthIndicator extends AbstractHealthIndicator {

   private static final String CACHES = "caches";
   private static final String CACHE_MANAGER_STATUS = "cache_manager_status";
   private static final String CLUSTER_HEALTH = "cluster_health";
   private static final String CLUSTER_NAME = "cluster_name";
   private static final String CLUSTER_SIZE = "cluster_size";
   private static final String COORDINATOR = "coordinator";
   private static final String MEMBERS = "members";
   private static final String NODE_ADDRESS = "node_address";
   private static final String NODE_NAME = "node_name";
   private static final String PHYSICAL_ADDRESSES = "physical_addresses";
   private static final String ROLLING_UPGRADE = "rolling_upgrade";
   private static final String VERSION = "version";

   private static final String UNKNOWN_VERSION = "unknown";

   /**
    * Asks a node for the physical addresses it listens on. Only the node itself can answer that, which is why
    * resolving the addresses of the whole membership takes a cluster-wide request.
    * <p>
    * The result is marshalled back from every member, so it is copied into an {@link ArrayList} rather than returned
    * as whatever list {@link CacheManagerInfo#getPhysicalAddressesRaw()} happens to produce.
    * </p>
    */
   private static final SerializableFunction<EmbeddedCacheManager, ArrayList<String>> PHYSICAL_ADDRESSES_OF_NODE =
         ecm -> new ArrayList<>(ecm.getCacheManagerInfo().getPhysicalAddressesRaw());

   private final EmbeddedCacheManager cacheManager;
   private final HealthProperties properties;

   public InfinispanEmbeddedHealthIndicator(EmbeddedCacheManager cacheManager, HealthProperties properties) {
      super("Infinispan embedded health check failed");
      this.cacheManager = cacheManager;
      this.properties = properties;
   }

   @Override
   protected void doHealthCheck(Health.Builder builder) {
      CacheManagerInfo info = cacheManager.getCacheManagerInfo();
      builder.withDetail(CACHE_MANAGER_STATUS, info.getCacheManagerStatus())
            .withDetail(CLUSTER_NAME, info.getClusterName())
            .withDetail(NODE_ADDRESS, info.getNodeAddress())
            .withDetail(NODE_NAME, info.getNodeName())
            .withDetail(VERSION, info.getVersion());

      ComponentStatus status = cacheManager.getStatus();
      if (!status.allowInvocations()) {
         // The Cache Manager is not running, so asking it for the health would only fail with a lifecycle exception.
         builder.status(toStatus(status));
         return;
      }

      // A single read of the cluster view backs both the size and the membership details. Reading the view twice
      // would let a member join or leave in between and report a size taken from one view next to the members of
      // another, which the tooling driving a rolling upgrade would see as a contradictory cluster state.
      List<Address> members = cacheManager.getMembers();

      builder.withDetail(CLUSTER_SIZE, clusterSize(members))
            .withDetail(COORDINATOR, info.isCoordinator())
            // The physical addresses of the local node. Resolving them for the other members would need a
            // cluster-wide request, which this indicator deliberately avoids.
            .withDetail(PHYSICAL_ADDRESSES, info.getPhysicalAddressesRaw());

      var health = cacheManager.getHealth();
      HealthStatus healthStatus = health.getClusterHealth().getHealthStatus();
      builder.status(toStatus(healthStatus))
            .withDetail(CLUSTER_HEALTH, healthStatus.name())
            .withDetail(CACHES, cacheHealth(health.getCacheHealth()));

      if (properties.getMembership().isEnabled()) {
         addMembership(builder, info, members);
      }
   }

   /**
    * The number of nodes in the cluster view. A Cache Manager without a transport has no view and counts as a cluster
    * of one, which is what {@link CacheManagerInfo#getClusterSize()} reports for it as well.
    */
   private static int clusterSize(List<Address> members) {
      return members == null || members.isEmpty() ? 1 : members.size();
   }

   /**
    * Maps a Cache Manager that does not allow invocations onto the {@link Status} reported to Actuator.
    * <p>
    * Only a Cache Manager that failed a lifecycle transition is {@link Status#DOWN}. Starting up and shutting down
    * are states that a healthy deployment passes through on every restart, so they are reported as
    * {@link Status#OUT_OF_SERVICE}: the node cannot serve requests, but nothing is broken and restarting it would
    * not help. The health endpoint of Infinispan Server draws the same distinction and deliberately stays
    * successful while the server is stopping, so that an orchestrator does not restart a node that is already
    * shutting down on purpose.
    * </p>
    */
   private static Status toStatus(ComponentStatus status) {
      return status == ComponentStatus.FAILED ? Status.DOWN : Status.OUT_OF_SERVICE;
   }

   /**
    * Maps the {@link HealthStatus} of the cluster onto the {@link Status} reported to Actuator.
    */
   private Status toStatus(HealthStatus healthStatus) {
      return switch (healthStatus) {
         case HEALTHY -> Status.UP;
         case HEALTHY_REBALANCING -> toStatus(properties.getRebalancingStatus());
         case INITIALIZING -> Status.OUT_OF_SERVICE;
         case DEGRADED, FAILED -> Status.DOWN;
      };
   }

   private static Status toStatus(RebalancingStatus rebalancingStatus) {
      return switch (rebalancingStatus) {
         case UP -> Status.UP;
         case OUT_OF_SERVICE -> Status.OUT_OF_SERVICE;
         case DOWN -> Status.DOWN;
      };
   }

   /**
    * The health of every cache the Cache Manager exposes, keyed by cache name. Private internal caches are left out
    * because the Cache Manager already hides them, but they are still accounted for in the overall cluster health.
    * <p>
    * A cache that is configured but has not been started yet is left out as well. Such a cache has no component
    * registry, so the Cache Manager reports it as {@link HealthStatus#FAILED}, while the cluster health skips it
    * altogether. Reporting it here would show a failed cache next to the {@code cluster_health} that calls the
    * cluster healthy.
    * </p>
    */
   private Map<String, String> cacheHealth(List<CacheHealth> cacheHealths) {
      Map<String, String> result = new TreeMap<>();
      for (CacheHealth cacheHealth : cacheHealths) {
         if (!cacheManager.cacheExists(cacheHealth.getCacheName())) {
            continue;
         }
         result.put(cacheHealth.getCacheName(), cacheHealth.getStatus().name());
      }
      return Collections.unmodifiableMap(result);
   }

   /**
    * Adds the address and the version of every cluster member, in view order, along with a flag telling whether the
    * members run different versions, which is the case while an in-place rolling upgrade is in progress. A Cache
    * Manager without a transport has no view, so it reports itself as the only member.
    * <p>
    * The addresses and the versions come from the local cluster view, so they cost nothing. The physical addresses
    * are only included when they are asked for, because they are the one part of the membership that a node cannot
    * answer for its peers.
    * </p>
    *
    * @param members the cluster view that {@link #doHealthCheck(Health.Builder)} read, so that the membership and the
    *                reported cluster size always describe the same view.
    */
   private void addMembership(Health.Builder builder, CacheManagerInfo info, List<Address> members) {
      boolean withPhysicalAddresses = properties.getMembership().isPhysicalAddresses();
      if (members == null || members.isEmpty()) {
         List<String> local = withPhysicalAddresses ? info.getPhysicalAddressesRaw() : null;
         builder.withDetail(MEMBERS,
                    List.of(member(info.getNodeAddress(), NodeVersion.INSTANCE.toString(), local)))
               .withDetail(ROLLING_UPGRADE, false);
         return;
      }

      Map<Address, List<String>> physicalAddresses = withPhysicalAddresses ? physicalAddresses() : Map.of();
      List<Map<String, Object>> details = new ArrayList<>(members.size());
      Set<NodeVersion> versions = new HashSet<>();
      for (Address member : members) {
         NodeVersion version = member.getVersion();
         // An address that does not advertise a version is no evidence that the members run different versions, so
         // it is rendered as unknown but must not raise the rolling upgrade flag on its own.
         if (version != null) {
            versions.add(version);
         }
         // A member that did not answer in time keeps an empty list rather than disappearing from the details, so
         // the shape stays the same for every member whenever the physical addresses are asked for.
         List<String> addresses = withPhysicalAddresses
               ? physicalAddresses.getOrDefault(member, List.of())
               : null;
         details.add(member(member.toString(), version == null ? UNKNOWN_VERSION : version.toString(), addresses));
      }
      builder.withDetail(MEMBERS, Collections.unmodifiableList(details))
            .withDetail(ROLLING_UPGRADE, versions.size() > 1);
   }

   /**
    * The physical addresses of every member that answers in time, resolved the way {@code GET /v2/cluster/members}
    * resolves them: every node is asked for its own addresses with a cluster-wide request.
    * <p>
    * Unlike the rest of this indicator, this does issue a remote invocation. It is bounded by
    * {@code infinispan.embedded.health.membership.timeout} on the request and again on the wait for it, and a member
    * that fails or does not answer is simply left out of the result instead of failing the health check, so polling
    * cannot hang while a member is unreachable.
    * </p>
    */
   private Map<Address, List<String>> physicalAddresses() {
      MembershipProperties membership = properties.getMembership();
      long timeout = Math.max(1, membership.getTimeout().toMillis());
      Map<Address, List<String>> resolved = new ConcurrentHashMap<>();
      try {
         cacheManager.executor()
               .timeout(timeout, TimeUnit.MILLISECONDS)
               .submitConsumer(PHYSICAL_ADDRESSES_OF_NODE, (address, addresses, throwable) -> {
                  if (throwable != null || addresses == null) {
                     return;
                  }
                  // The local node is called back with a null address.
                  Address member = address == null ? cacheManager.getAddress() : address;
                  if (member != null) {
                     resolved.put(member, List.copyOf(addresses));
                  }
               })
               .get(timeout, TimeUnit.MILLISECONDS);
      } catch (InterruptedException e) {
         Thread.currentThread().interrupt();
      } catch (Exception e) {
         // Reporting the members without their physical addresses is better than failing the whole health check
         // because one member is slow or unreachable, which is exactly what happens during a rolling upgrade.
      }
      return resolved;
   }

   private static Map<String, Object> member(String nodeAddress, String version, List<String> physicalAddresses) {
      Map<String, Object> member = new LinkedHashMap<>(3);
      member.put(NODE_ADDRESS, nodeAddress);
      member.put(VERSION, version);
      if (physicalAddresses != null) {
         member.put(PHYSICAL_ADDRESSES, physicalAddresses);
      }
      return Collections.unmodifiableMap(member);
   }
}
