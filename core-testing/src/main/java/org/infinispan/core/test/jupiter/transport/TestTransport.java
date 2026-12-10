package org.infinispan.core.test.jupiter.transport;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.remoting.transport.jgroups.JGroupsTransport;

/**
 * Configures JGroups transport for test clusters with automatic isolation.
 * <p>
 * Each cluster gets a unique cluster name and multicast group/port pair (or TCP port range) to enable parallel test
 * execution without interference. The stacks live in XML files next to this class.
 * <p>
 * The multicast groups and ports follow the same scheme as {@code JGroupsConfigBuilder} in the core test framework:
 * the cluster with offset {@code N} uses the group {@code 239.10.10.N} and the multicast port
 * {@code 32000 + N}. Ports are kept below the ephemeral port range of the operating system, so that they cannot clash
 * with sockets which bind an arbitrary port.
 *
 * @since 16.2
 */
public final class TestTransport {

   /**
    * Matches {@code JGroupsConfigBuilder.MCAST_PORT_BASE}.
    */
   private static final int MCAST_PORT_BASE = 32000;
   /**
    * Every offset maps to a distinct group {@code 239.10.10.<offset>}, and the last octet is limited to 255.
    */
   private static final int MAX_CLUSTERS = 256;
   private static final String MCAST_GROUP_PREFIX = "239.10.10.";

   /**
    * Matches {@code JGroupsConfigBuilder.BASE_TCP_PORT}.
    */
   private static final int BASE_TCP_PORT = 7900;
   private static final int MAX_NODES_PER_CLUSTER = 50;

   private static final String UDP_STACK = loadStack("test-udp.xml");
   private static final String TCP_STACK = loadStack("test-tcp.xml");
   private static final String XSITE_STACK = loadStack("test-xsite.xml");

   private static final AtomicInteger CLUSTER_COUNTER = new AtomicInteger(0);
   private static final Queue<Integer> FREE_OFFSETS = new ConcurrentLinkedQueue<>();

   private TestTransport() {
   }

   /**
    * Allocates a unique offset, and therefore a unique multicast group and port pair, for a new cluster.
    * <p>
    * Offsets of closed clusters are returned by {@link #releasePortOffset(int)} and reused, so that a long running JVM
    * never exhausts the 256 available groups.
    *
    * @throws IllegalStateException if the 256 multicast groups are all in use
    */
   public static int allocatePortOffset() {
      Integer free = FREE_OFFSETS.poll();
      if (free != null) {
         return free;
      }
      int offset = CLUSTER_COUNTER.getAndIncrement();
      if (offset >= MAX_CLUSTERS) {
         throw new IllegalStateException("All " + MAX_CLUSTERS + " multicast groups available to tests are in use");
      }
      return offset;
   }

   /**
    * Releases an offset previously obtained from {@link #allocatePortOffset()}.
    */
   public static void releasePortOffset(int portOffset) {
      if (portOffset >= 0 && portOffset < MAX_CLUSTERS) {
         FREE_OFFSETS.add(portOffset);
      }
   }

   /**
    * Configures the global configuration builder with clustered transport
    * suitable for testing.
    *
    * @param gcb            the global configuration builder
    * @param clusterName    unique cluster name for isolation
    * @param transportStack the JGroups stack to use (e.g. "test-udp", "test-tcp")
    * @param nodeIndex      index of the node within the cluster
    * @param portOffset     shared port offset for this cluster (from {@link #allocatePortOffset()})
    */
   public static void configure(GlobalConfigurationBuilder gcb, String clusterName,
                                String transportStack, int nodeIndex, int portOffset) {
      gcb.transport().defaultTransport()
            .clusterName(clusterName)
            .nodeName(clusterName + "-" + nodeIndex)
            .addProperty(JGroupsTransport.CONFIGURATION_STRING,
                  buildStack(transportStack, portOffset));
   }

   /**
    * Configures the global configuration builder with clustered transport
    * that includes RELAY2 for cross-site communication.
    *
    * @param gcb               the global configuration builder
    * @param clusterName       unique cluster name for this site's internal cluster
    * @param siteName          this node's site name
    * @param bridgeClusterName unique name for the RELAY2 bridge cluster
    * @param nodeIndex         index of the node within the site
    * @param portOffset        shared port offset for this site (from {@link #allocatePortOffset()})
    */
   public static void configureXSite(GlobalConfigurationBuilder gcb, String clusterName,
                                     String siteName, String bridgeClusterName,
                                     int nodeIndex, int portOffset) {
      gcb.transport().defaultTransport()
            .clusterName(clusterName)
            .nodeName(clusterName + "-" + nodeIndex)
            .addProperty(JGroupsTransport.CONFIGURATION_STRING,
                  buildXSiteStack(portOffset, siteName, bridgeClusterName));
   }

   private static String buildStack(String baseStack, int portOffset) {
      if (baseStack.contains("tcp")) {
         return TCP_STACK.replace("${bind_port}", Integer.toString(BASE_TCP_PORT + portOffset * MAX_NODES_PER_CLUSTER));
      } else {
         return udpStack(portOffset);
      }
   }

   private static String buildXSiteStack(int portOffset, String siteName, String bridgeClusterName) {
      return udpStack(XSITE_STACK, portOffset)
            .replace("${site}", siteName)
            .replace("${bridge_name}", bridgeClusterName);
   }

   private static String udpStack(int portOffset) {
      return udpStack(UDP_STACK, portOffset);
   }

   private static String udpStack(String stack, int portOffset) {
      return stack.replace("${mcast_addr}", MCAST_GROUP_PREFIX + portOffset)
            .replace("${mcast_port}", Integer.toString(MCAST_PORT_BASE + portOffset));
   }

   private static String loadStack(String name) {
      String resource = "/" + TestTransport.class.getPackageName().replace('.', '/') + "/" + name;
      try (InputStream is = TestTransport.class.getResourceAsStream(resource)) {
         if (is == null) {
            throw new IllegalStateException("JGroups stack " + resource + " not found on the classpath");
         }
         return new String(is.readAllBytes(), StandardCharsets.UTF_8);
      } catch (IOException e) {
         throw new UncheckedIOException("Failed to read JGroups stack " + resource, e);
      }
   }
}
