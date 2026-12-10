package org.infinispan.core.test.jupiter;

import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.infinispan.commons.logging.Log;
import org.infinispan.commons.logging.LogFactory;
import org.infinispan.commons.time.ControlledTimeService;
import org.infinispan.commons.time.TimeService;
import org.infinispan.configuration.cache.Configuration;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.configuration.parsing.ConfigurationBuilderHolder;
import org.infinispan.configuration.parsing.ParserRegistry;
import org.infinispan.core.test.jupiter.transport.TestTransport;
import org.infinispan.factories.GlobalComponentRegistry;
import org.infinispan.factories.impl.BasicComponentRegistry;
import org.infinispan.manager.DefaultCacheManager;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.protostream.SerializationContextInitializer;

/**
 * Manages a cluster of {@link EmbeddedCacheManager} instances.
 * <p>
 * Created once per test class and destroyed when no longer needed.
 * Each cluster is isolated via a unique JGroups cluster name and LOCAL_PING discovery.
 * <p>
 * Supports dynamic membership changes via {@link #addNode()} and {@link #kill(int)}.
 *
 * @since 16.2
 */
class ClusterHandle implements AutoCloseable {

   private static final Log log = LogFactory.getLog(ClusterHandle.class);

   private final List<EmbeddedCacheManager> managers;
   private final ControlledTimeService timeService;
   private final String clusterName;
   private final String transportStack;
   private final String configFile;
   private final List<SerializationContextInitializer> contextInitializers;
   private final boolean globalState;
   private final Path stateBaseDir;
   private final Map<Integer, Path> nodeStateDirs;
   private final Map<String, Configuration> cacheConfigurations;
   private int portOffset = -1;
   private int nodeCounter;
   private boolean closed;

   ClusterHandle(int numNodes, boolean controlledTime, String transportStack, String configFile,
                 List<SerializationContextInitializer> contextInitializers, boolean globalState) {
      this.managers = new ArrayList<>(numNodes);
      this.timeService = controlledTime ? new ControlledTimeService() : null;
      this.transportStack = transportStack;
      this.configFile = configFile;
      this.contextInitializers = contextInitializers;
      this.globalState = globalState;
      this.nodeStateDirs = new HashMap<>();
      this.cacheConfigurations = new HashMap<>();
      this.clusterName = "ISPN-test-" + System.nanoTime();

      if (globalState) {
         try {
            this.stateBaseDir = Files.createTempDirectory("ispn-test-state-");
         } catch (IOException e) {
            throw new UncheckedIOException("Failed to create state directory", e);
         }
      } else {
         this.stateBaseDir = null;
      }

      try {
         for (int i = 0; i < numNodes; i++) {
            managers.add(createManager(numNodes > 1));
         }

         if (numNodes > 1) {
            waitForClusterToForm();
         }
      } catch (Throwable t) {
         // Clean up partially constructed resources: the extension only closes
         // this handle after the constructor completes successfully
         close();
         throw t;
      }
   }

   /**
    * Creates and starts a new node, adding it to the cluster.
    *
    * @return the new cache manager
    */
   EmbeddedCacheManager addNode() {
      EmbeddedCacheManager manager = createManager(true);
      managers.add(manager);
      try {
         // Reproduce the cache configurations defined so far on the new node
         cacheConfigurations.forEach(manager::defineConfiguration);
         waitForClusterToForm();
         return manager;
      } catch (Throwable t) {
         // Do not leave a started manager behind if the node could not be added
         managers.remove(manager);
         try {
            manager.stop();
         } catch (Exception e) {
            log.warnf(e, "Failed to stop cache manager after the node could not be added");
         }
         throw t;
      }
   }

   /**
    * Stops and removes the cache manager at the given index.
    *
    * @param index the node index to kill
    */
   void kill(int index) {
      EmbeddedCacheManager manager = managers.remove(index);
      try {
         manager.stop();
      } catch (Exception e) {
         log.warnf(e, "Failed to stop cache manager at index %d", index);
      }
      if (!managers.isEmpty() && managers.size() > 1) {
         waitForClusterToForm();
      }
   }

   /**
    * Stops the node at the given index and restarts it, preserving its
    * persistent state directory. Requires {@code globalState = true}.
    *
    * @param index the node index to restart
    * @return the new cache manager
    */
   EmbeddedCacheManager restart(int index) {
      if (!globalState) {
         throw new IllegalStateException(
               "restart() requires globalState = true. Set @InfinispanCluster(globalState = true)");
      }

      EmbeddedCacheManager old = managers.get(index);

      // Find the node ID that was assigned to this manager
      int nodeId = findNodeId(old);

      try {
         old.stop();
      } catch (Exception e) {
         log.warnf(e, "Failed to stop cache manager at index %d before restarting it", index);
      }

      // Recreate with the same state directory
      EmbeddedCacheManager manager = null;
      try {
         manager = createManagerWithNodeId(true, nodeId);
         // Restore the cache configurations defined on the old manager: they are
         // not part of the configuration file, so parseConfiguration() loses them
         cacheConfigurations.forEach(manager::defineConfiguration);
         managers.set(index, manager);

         if (managers.size() > 1) {
            waitForClusterToForm();
         }

         return manager;
      } catch (Throwable t) {
         // Do not leak the replacement manager if it could not be fully started
         if (manager != null) {
            try {
               manager.stop();
            } catch (Exception e) {
               log.warnf(e, "Failed to stop replacement cache manager at index %d", index);
            }
         }
         throw t;
      }
   }

   private int findNodeId(EmbeddedCacheManager manager) {
      String persistentLocation = manager.getCacheManagerConfiguration()
            .globalState().persistentLocation();
      for (var entry : nodeStateDirs.entrySet()) {
         if (entry.getValue().toString().equals(persistentLocation)) {
            return entry.getKey();
         }
      }
      throw new IllegalStateException("Could not find node ID for manager at " + persistentLocation);
   }

   List<EmbeddedCacheManager> managers() {
      return managers;
   }

   /**
    * Defines a cache configuration on all current nodes and records it so that
    * nodes added later (via {@link #addNode()} or {@link #restart(int)}) can
    * reproduce it.
    */
   void defineCache(String cacheName, Configuration configuration) {
      cacheConfigurations.put(cacheName, configuration);
      for (EmbeddedCacheManager manager : managers) {
         manager.defineConfiguration(cacheName, configuration);
      }
   }

   /**
    * Forgets recorded cache configurations so that nodes created later do not
    * inherit them. The configurations are not removed from existing managers.
    *
    * @param cacheNames the cache names to forget
    */
   void forgetCaches(Collection<String> cacheNames) {
      cacheNames.forEach(cacheConfigurations::remove);
   }

   ControlledTimeService timeService() {
      return timeService;
   }

   /**
    * Resets the controlled time service, if any, so that time advanced by one
    * test does not leak into the following tests.
    */
   void resetTimeService() {
      if (timeService != null) {
         timeService.reset();
      }
   }

   void waitForClusterToForm() {
      int expectedSize = managers.size();
      if (expectedSize <= 1) return;
      await().atMost(30, TimeUnit.SECONDS)
            .pollInterval(100, TimeUnit.MILLISECONDS)
            .untilAsserted(() -> {
               for (EmbeddedCacheManager manager : managers) {
                  int viewSize = manager.getMembers() != null ? manager.getMembers().size() : 0;
                  if (viewSize != expectedSize) {
                     throw new AssertionError("Expected " + expectedSize + " members but got " + viewSize);
                  }
               }
            });
   }

   boolean globalState() {
      return globalState;
   }

   @Override
   public void close() {
      if (closed) {
         return;
      }
      closed = true;

      for (int i = managers.size() - 1; i >= 0; i--) {
         try {
            managers.get(i).stop();
         } catch (Exception e) {
            log.warnf(e, "Failed to stop cache manager at index %d", i);
         }
      }
      managers.clear();

      // Clean up state directories
      if (stateBaseDir != null) {
         deleteDirectory(stateBaseDir);
      }
      TestTransport.releasePortOffset(portOffset);
   }

   private EmbeddedCacheManager createManager(boolean clustered) {
      return createManagerWithNodeId(clustered, nodeCounter++);
   }

   /**
    * Allocates the cluster's port offset on first use, so that a cluster which never starts a transport does not take
    * one of the limited multicast groups.
    */
   private synchronized int clusterPortOffset() {
      if (portOffset < 0) {
         portOffset = TestTransport.allocatePortOffset();
      }
      return portOffset;
   }

   private EmbeddedCacheManager createManagerWithNodeId(boolean clustered, int nodeId) {
      ConfigurationBuilderHolder holder = parseConfiguration(configFile);
      GlobalConfigurationBuilder gcb = holder.getGlobalConfigurationBuilder();

      if (clustered) {
         TestTransport.configure(gcb, clusterName, transportStack, nodeId, clusterPortOffset());
      } else {
         gcb.nonClusteredDefault();
      }

      gcb.defaultCacheName(null);

      for (SerializationContextInitializer sci : contextInitializers) {
         gcb.serialization().addContextInitializer(sci);
      }

      if (globalState) {
         Path nodeDir = stateBaseDir.resolve("node-" + nodeId);
         try {
            Files.createDirectories(nodeDir);
         } catch (IOException e) {
            throw new UncheckedIOException("Failed to create node state directory", e);
         }
         nodeStateDirs.put(nodeId, nodeDir);
         gcb.globalState().enable()
               .persistentLocation(nodeDir.toString())
               .sharedPersistentLocation(nodeDir.toString())
               .temporaryLocation(nodeDir.resolve("tmp").toString());
      }

      EmbeddedCacheManager manager = new DefaultCacheManager(holder, true);

      if (timeService != null) {
         replaceTimeService(manager, timeService);
      }

      return manager;
   }

   private static ConfigurationBuilderHolder parseConfiguration(String configFile) {
      if (configFile == null || configFile.isEmpty()) {
         return new ConfigurationBuilderHolder();
      }
      try {
         return new ParserRegistry().parseFile(configFile);
      } catch (IOException e) {
         throw new UncheckedIOException("Failed to parse configuration file: " + configFile, e);
      }
   }

   private static void replaceTimeService(EmbeddedCacheManager manager, TimeService timeService) {
      GlobalComponentRegistry gcr = SecurityActions.getGlobalComponentRegistry(manager);
      BasicComponentRegistry bcr = gcr.getComponent(BasicComponentRegistry.class);
      bcr.replaceComponent(TimeService.class.getName(), timeService, true);
      gcr.rewire();
   }

   private static void deleteDirectory(Path dir) {
      try (var stream = Files.walk(dir)) {
         stream.sorted(Comparator.reverseOrder())
               .forEach(path -> {
                  try {
                     Files.deleteIfExists(path);
                  } catch (IOException ignored) {
                  }
               });
      } catch (IOException ignored) {
      }
   }
}
