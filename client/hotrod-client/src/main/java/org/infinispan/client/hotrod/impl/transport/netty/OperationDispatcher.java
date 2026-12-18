package org.infinispan.client.hotrod.impl.transport.netty;

import static org.infinispan.client.hotrod.logging.Log.HOTROD;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.StampedLock;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;

import org.infinispan.client.hotrod.CacheTopologyInfo;
import org.infinispan.client.hotrod.FailoverRequestBalancingStrategy;
import org.infinispan.client.hotrod.configuration.ClientIntelligence;
import org.infinispan.client.hotrod.configuration.ClusterConfiguration;
import org.infinispan.client.hotrod.configuration.Configuration;
import org.infinispan.client.hotrod.configuration.ServerConfiguration;
import org.infinispan.client.hotrod.event.impl.ClientEventDispatcher;
import org.infinispan.client.hotrod.event.impl.ClientListenerNotifier;
import org.infinispan.client.hotrod.exceptions.HotRodClientException;
import org.infinispan.client.hotrod.exceptions.RemoteIllegalLifecycleStateException;
import org.infinispan.client.hotrod.exceptions.RemoteNodeSuspectException;
import org.infinispan.client.hotrod.exceptions.TransportException;
import org.infinispan.client.hotrod.impl.ClientTopology;
import org.infinispan.client.hotrod.impl.TopologyInfo;
import org.infinispan.client.hotrod.impl.Util;
import org.infinispan.client.hotrod.impl.consistenthash.ConsistentHash;
import org.infinispan.client.hotrod.impl.consistenthash.SegmentConsistentHash;
import org.infinispan.client.hotrod.impl.operations.AddClientListenerOperation;
import org.infinispan.client.hotrod.impl.operations.AddPrimaryNearCacheClientListenerOperation;
import org.infinispan.client.hotrod.impl.operations.ClientListenerOperation;
import org.infinispan.client.hotrod.impl.operations.DelegatingHotRodOperation;
import org.infinispan.client.hotrod.impl.operations.HotRodBulkOperation;
import org.infinispan.client.hotrod.impl.operations.HotRodOperation;
import org.infinispan.client.hotrod.impl.operations.NoCachePingOperation;
import org.infinispan.client.hotrod.impl.operations.NoHotRodOperation;
import org.infinispan.client.hotrod.impl.protocol.Codec;
import org.infinispan.client.hotrod.impl.protocol.HotRodConstants;
import org.infinispan.client.hotrod.impl.topology.CacheInfo;
import org.infinispan.client.hotrod.impl.topology.ClusterInfo;
import org.infinispan.client.hotrod.logging.Log;
import org.infinispan.client.hotrod.logging.LogFactory;
import org.infinispan.commons.reactive.Functions;
import org.infinispan.commons.reactive.RxJavaInterop;
import org.infinispan.commons.stat.CounterTracker;
import org.infinispan.commons.time.TimeService;
import org.infinispan.commons.util.IntSet;
import org.infinispan.commons.util.concurrent.CompletionStages;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.errorprone.annotations.concurrent.GuardedBy;

import io.netty.channel.Channel;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.DecoderException;
import io.reactivex.rxjava3.core.Completable;

/**
 * This class handles dispatching various HotRodOperations to the appropriate server.
 * It also handles retries and failover operations.
 * <p>
 * Depending upon the operation it is first determined which server it should go to, it is then
 * sent to the ChannelHandler which creates a new channel if needed for the operation which then
 * hands it off to the OperationChannel which actually dispatches the command to the socket.
 * <p>
 * When an operation is dispatched it is first registered with the {@link HeaderDecoder} so
 * that its response can be processed.
 */
public class OperationDispatcher {
   private static final Log log = LogFactory.getLog(OperationDispatcher.class);
   public static final String DEFAULT_CLUSTER_NAME = "___DEFAULT-CLUSTER___";

   private final StampedLock lock = new StampedLock();
   private final List<ClusterInfo> clusters;
   private final int maxRetries;
   // TODO: need to add to this on retries
   private final AtomicLong retryCounter = new AtomicLong();
   // The internal state of this is not thread safe
   @GuardedBy("lock")
   private final TopologyInfo topologyInfo;
   @GuardedBy("lock")
   private CompletableFuture<Void> clusterSwitchStage;
   // Servers for which the last connection attempt failed - when this matches the current topology we will
   // fail back to initial list and if all of those fail we fail over to a different cluster if present

   // This is normally null, however when a cluster switch happens this will be initialized and any currently
   // pending operations will be added to it. Then when a command is completed it will be removed from this
   // Set and set back to null again when empty
   @GuardedBy("lock")
   private Set<HotRodOperation<?>> priorAgeOperations = null;

   // This can only be written to when holding the writeLock for lock
   private final Set<SocketAddress> connectionFailedServers;
   private final ChannelHandler channelHandler;
   private final ExecutorService executorService;
   private final CopyOnWriteArrayList<Runnable> codecChangeListeners = new CopyOnWriteArrayList<>();
   // Guarded by this. Keep the monitor before the topology StampedLock, including listener callbacks.
   private final PrimaryTopologyTracker primaryTopologyTracker = new PrimaryTopologyTracker(this);

   private final TimeService timeService;

   private final ClientListenerNotifier clientListenerNotifier;
   private final CounterTracker totalRetriesMetric;
   private volatile boolean isRunning;
   private final long awaitTimeout;

   // Track caches that have been degraded from AUTO to BASIC intelligence
   @GuardedBy("lock")
   private final Set<String> degradedCaches = new HashSet<>();

   public OperationDispatcher(Configuration configuration, ExecutorService executorService, TimeService timeService,
                              ClientListenerNotifier clientListenerNotifier, Consumer<ChannelPipeline> pipelineDecorator) {
      this.executorService = executorService;
      this.timeService = timeService;
      this.clientListenerNotifier = clientListenerNotifier;
      this.maxRetries = configuration.maxRetries();
      this.awaitTimeout = Math.max(TimeUnit.MINUTES.toMillis(2), configuration.socketTimeout());

      this.connectionFailedServers = configuration.serverFailureTimeout() > 0 ?
            Collections.newSetFromMap(Caffeine.newBuilder()
                  .expireAfterWrite(configuration.serverFailureTimeout(), TimeUnit.MILLISECONDS)
                  .<SocketAddress, Boolean>build().asMap())
            : ConcurrentHashMap.newKeySet();

      List<InetSocketAddress> initialServers = new ArrayList<>();
      for (ServerConfiguration server : configuration.servers()) {
         initialServers.add(InetSocketAddress.createUnresolved(server.host(), server.port()));
      }
      ClusterInfo mainCluster = new ClusterInfo(DEFAULT_CLUSTER_NAME, initialServers, configuration.clientIntelligence(),
            configuration.security().ssl().sniHostName());

      this.topologyInfo = new TopologyInfo(configuration, mainCluster);

      List<ClusterInfo> clustersDefinitions = new ArrayList<>();
      if (log.isDebugEnabled()) {
         log.debugf("Statically configured servers: %s", initialServers);
         log.debugf("Tcp no delay = %b; client socket timeout = %d ms; connect timeout = %d ms",
               configuration.tcpNoDelay(), configuration.socketTimeout(), configuration.connectionTimeout());
      }

      if (!configuration.clusters().isEmpty()) {
         for (ClusterConfiguration clusterConfiguration : configuration.clusters()) {
            List<InetSocketAddress> alternateServers = new ArrayList<>();
            for (ServerConfiguration server : clusterConfiguration.getCluster()) {
               alternateServers.add(InetSocketAddress.createUnresolved(server.host(), server.port()));
            }
            ClientIntelligence intelligence = clusterConfiguration.getClientIntelligence() != null ?
                  clusterConfiguration.getClientIntelligence() :
                  configuration.clientIntelligence();

            String sniHostName = clusterConfiguration.sniHostName() != null ? clusterConfiguration.sniHostName() : configuration.security().ssl().sniHostName();
            ClusterInfo alternateCluster =
                  new ClusterInfo(clusterConfiguration.getClusterName(), alternateServers, intelligence, sniHostName);
            log.debugf("Add secondary cluster: %s", alternateCluster);
            clustersDefinitions.add(alternateCluster);
         }
         clustersDefinitions.add(mainCluster);
      }
      clusters = List.copyOf(clustersDefinitions);

      // Use the configuration sni host name
      channelHandler = new ChannelHandler(configuration, topologyInfo.getCluster().getSniHostName(), executorService,
            this, pipelineDecorator);

      topologyInfo.getOrCreateCacheInfo(HotRodConstants.DEFAULT_CACHE_NAME);
      totalRetriesMetric = configuration.metricRegistry().createCounter("connection.pool.retries", "The total number of retries", Map.of(), null);
   }

   public CacheInfo getCacheInfo(String cacheName) {
      // This method is invoked for EVERY key based cache operation, so we optimize the optimistic read mode
      long stamp = lock.tryOptimisticRead();
      CacheInfo cacheInfo = topologyInfo.getCacheInfo(cacheName);
      if (!lock.validate(stamp)) {
         stamp = lock.readLock();
         try {
            cacheInfo = topologyInfo.getCacheInfo(cacheName);
         } finally {
            lock.unlockRead(stamp);
         }
      }
      return cacheInfo;
   }

   ClusterInfo getClusterInfo() {
      long stamp = lock.readLock();
      try {
         return topologyInfo.getCluster();
      } finally {
         lock.unlockRead(stamp);
      }
   }

   public TimeService getTimeService() {
      return timeService;
   }

   public ClientListenerNotifier getClientListenerNotifier() {
      return clientListenerNotifier;
   }

   public void start() {
      isRunning = true;
      await(CompletionStages.performSequentially(topologyInfo.getCluster().getInitialServers().iterator(),
            sa -> channelHandler.startChannelIfNeeded(sa)
                  .exceptionally(t -> {
                     if (log.isTraceEnabled())
                        log.tracef(t, "Ignoring exception establishing a connection to initial server %s", sa);
                     return null;
                  })));
   }

   public void stop() {
      try {
         isRunning = false;
         channelHandler.close();
      } catch (Exception e) {
         log.warn("Exception while shutting down the operation dispatcher.", e);
      }
   }

   public OperationChannel getHandlerForAddress(SocketAddress socketAddress) {
      return channelHandler.getChannelForAddress(socketAddress);
   }

   public <E> CompletionStage<E> execute(HotRodOperation<E> operation) {
      assert !(operation.isInstanceOf(ClientListenerOperation.class));
      return execute(operation, Set.of());
   }

   public <E, O extends HotRodOperation<E>> CompletionStage<E> executeBulk(String cacheName, HotRodBulkOperation<?, E, O> operation) {
      return operation.executeOperations(identifyOperationTarget(cacheName, connectionFailedServers),
            this::executeOnSingleAddress);
   }

   public <E, O extends HotRodOperation<E>> CompletionStage<E> executeBulk(String cacheName, HotRodBulkOperation<?, E, O> operation,
                                                                            short requiredOpCode,
                                                                            BiFunction<O, SocketAddress, CompletionStage<E>> fallbackInvoker) {
      return operation.executeOperations(identifyOperationTarget(cacheName, connectionFailedServers),
            (op, addr) -> {
               OperationChannel ch = channelHandler.getChannelForAddress(addr);
               if (ch == null)
                  return executeOnSingleAddress(op, addr);

               // A channel trying to connect doesn't have a codec yet, since negotiation hasn't taken place.
               // Wait until the connection happened and then proceed with the check and operations.
               // If the connection fails, or the channel is closed, it goes through execute on a single address, which redirects and retries.
               return ch.acceptingRequests()
                     .handle((ignored, t) -> t != null || !ch.isAcceptingRequests() || ch.isOpSupported(requiredOpCode)
                           ? executeOnSingleAddress(op, addr)
                           : fallbackInvoker.apply(op, addr))
                     .thenCompose(Function.identity());
            });
   }

   public CompletionStage<Channel> executeAddListener(ClientListenerOperation operation) {
      return executeAddListener(operation, getBalancer(operation.getCacheName()).nextServer(Set.of()));
   }

   public CompletionStage<Channel> executeAddListener(ClientListenerOperation operation, SocketAddress target) {
      // Unfortunately, we have to do this preemptively for the case when a listener has included current state
      // as that will not complete until all initial events have been received
      if (operation.isInstanceOf(AddPrimaryNearCacheClientListenerOperation.class)) {
         // The listener owns its dispatcher. A registration that outlived its listener must not create another one.
         if (!clientListenerNotifier.addAddress(operation.listenerId, target)) {
            return CompletableFuture.failedFuture(new IllegalStateException("Primary listener removed"));
         }
      } else {
         clientListenerNotifier.addDispatcher(operation.listenerId, target, operation,
               (id, op) -> ClientEventDispatcher.create(op, () -> {/* TODO s*/}));
      }
      // Note this is done here, to guarantee this is lambda is ALWAYS invoked in the event loop after completion
      // This allows a retry with a different address to be protected from concurrent events being raised
      operation.whenComplete((channel, t) -> {
         if (t != null) {
            log.errorf("Error encountered trying to add listener %s", operation.listener);
            clientListenerNotifier.removeClientListener(operation.listenerId, target);
         } else {
            SocketAddress unresolvedAddress = ChannelRecord.of(channel);
            if (unresolvedAddress != target) {
               // we have to reinstall the dispatcher with the correct address
               clientListenerNotifier.replaceAddress(operation.listenerId, target, unresolvedAddress);
            }
            addListener(unresolvedAddress, operation.listenerId);
            clientListenerNotifier.startClientListener(operation.listenerId);
         }
      });

      return executeOnSingleAddress(operation, target);
   }

   private Function<Object, SocketAddress> identifyOperationTarget(String cacheName, Set<SocketAddress> failedServers) {
      CacheInfo info = getCacheInfo(cacheName);
      if (info != null && info.getConsistentHash() != null) {
         ConsistentHash ch = info.getConsistentHash();
         return ch::getServer;
      }

      FailoverRequestBalancingStrategy frbs = getBalancer(cacheName);
      return obj -> frbs.nextServer(failedServers);
   }

   public <E> CompletionStage<E> execute(HotRodOperation<E> operation, Set<SocketAddress> opFailedServers) {
      Object routingObj = operation.getRoutingObject();
      SocketAddress targetAddress = null;
      if (routingObj != null) {
         targetAddress = addressForObject(routingObj, operation.getCacheName(), opFailedServers);
      }
      if (targetAddress == null) {
         Set<SocketAddress> exclude = opFailedServers;
         if (!connectionFailedServers.isEmpty()) {
            if (exclude.isEmpty()) {
               exclude = connectionFailedServers;
            } else {
               exclude = new HashSet<>(exclude);
               exclude.addAll(connectionFailedServers);
            }
         }
         targetAddress = getBalancer(operation.getCacheName()).nextServer(exclude);
      }
      return executeOnSingleAddress(operation, targetAddress);
   }

   public SocketAddress addressForObject(Object routingObject, String cacheName) {
      return addressForObject(routingObject, cacheName, Set.of());
   }

   protected SocketAddress addressForObject(Object routingObject, String cacheName, Set<SocketAddress> opFailedServers) {
      CacheInfo cacheInfo = getCacheInfo(cacheName);
      if (cacheInfo != null && cacheInfo.getConsistentHash() != null) {
         SocketAddress server = cacheInfo.getConsistentHash().getServer(routingObject);
         if (server != null && !opFailedServers.contains(server)) {
            return server;
         }
      }
      return null;
   }

   /**
    * Deterministically compute a target server for the given cache name.
    *
    * <p>
    * This method ensures that multiple independent operations on the same cache name will consistently route to the
    * same server.
    * </p>
    *
    * @param cacheName the cache name to route by
    * @return the target server address for this cache name
    */
   public SocketAddress addressForCache(String cacheName) {
      List<InetSocketAddress> topologyServers = getServers(cacheName);
      if (topologyServers == null)
         topologyServers = getClusterInfo().getInitialServers();
      return topologyServers.get(Math.floorMod(cacheName.hashCode(), topologyServers.size()));
   }

   public <E> CompletionStage<E> executeOnSingleAddress(HotRodOperation<E> operation, SocketAddress socketAddress) {
      if (operation == null) {
         throw new IllegalArgumentException("Operation cannot be null");
      }
      // We do an empty check, as contains will perform hashCode on the socketAddress creating a String object
      if (!connectionFailedServers.isEmpty() && connectionFailedServers.contains(socketAddress)) {
         if (operation.supportRetry()) {
            SocketAddress alternative = getBalancer(operation.getCacheName()).nextServer(connectionFailedServers);
            if (!connectionFailedServers.contains(alternative)) {
               log.tracef("Server %s is suspected, trying %s for %s", socketAddress, alternative, operation);
               socketAddress = alternative;
            }
         }
      }
      log.tracef("Dispatching %s to %s", operation, socketAddress);
      long stamp = lock.tryOptimisticRead();
      OperationChannel operationChannel = channelHandler.getOrCreateChannelForAddress(socketAddress);
      operationChannel.sendOperation(operation);
      // If the lock stamp changed - that means a channel may have been modified, verify if it was ours
      if (!lock.validate(stamp)) {
         // Note we don't need to acquire the read lock as channelHandler#getChannelForAddress is thread safe. The
         // callers would acquire the write lock will try to shut down operations, so all we have to do is
         // check our own operation only if it is present or not in the queue.
         handleChannelChangePossibility(operation, socketAddress, operationChannel);
      }
      return operation.asCompletableFuture();
   }

   private void handleChannelChangePossibility(HotRodOperation<?> operation, SocketAddress socketAddress,
                                                   OperationChannel operationChannel) {
      log.tracef("Concurrent topology update while sending operation %s", operation);
      OperationChannel otherChannel = channelHandler.getChannelForAddress(socketAddress);
      // If the channel no longer matches then we have to see if our operation needs to be resubmitted or not
      if (otherChannel != operationChannel) {
         // We only worry about the queue, as any submitted operation will be handled by the close/gracefulClose methods
         if (operationChannel.pendingChannelOperations().remove(operation)) {
            log.tracef("Our channel no longer exists so resubmitting operation %s", operation);
            // Note this can't use the single arg execute method as we may have received a AddClientListener
            // operation. And if we did it already registered itself so we don't call executeAddListener.
            resubmit(operation, socketAddress);
         } else {
            log.tracef("Operation %s already sent to prior channel, so allowing it to complete", operation);
         }
      } else {
         log.tracef("Our channel did not change, so operation %s can continue unchanged", operation);
      }
   }

   public FailoverRequestBalancingStrategy getBalancer(String cacheName) {
      long stamp = lock.tryOptimisticRead();
      FailoverRequestBalancingStrategy balancer = topologyInfo.getOrCreateCacheInfo(cacheName).getBalancer();
      if (!lock.validate(stamp)) {
         stamp = lock.readLock();
         try {
            balancer = topologyInfo.getOrCreateCacheInfo(cacheName).getBalancer();
         } finally {
            lock.unlockRead(stamp);
         }
      }
      return balancer;
   }

   public ClientIntelligence getClientIntelligence() {
      return getClusterInfo().getIntelligence();
   }

   /**
    * The intelligence a given cache is currently using, which is what its request headers carry. This is never
    * {@link ClientIntelligence#AUTO}, and it is {@link ClientIntelligence#BASIC} once AUTO has degraded the cache.
    *
    * @param cacheName the cache to inspect, may be {@code null} when the response is not tied to a cache.
    */
   public ClientIntelligence getClientIntelligence(String cacheName) {
      if (cacheName != null) {
         CacheInfo cacheInfo = topologyInfo.getCacheInfo(cacheName);
         if (cacheInfo != null) {
            return cacheInfo.getClientIntelligence();
         }
      }
      return getClientIntelligence().getEffectiveIntelligence();
   }

   public CacheTopologyInfo getCacheTopologyInfo(String cacheName) {
      return getCacheInfo(cacheName).getCacheTopologyInfo();
   }

   public ClientTopology getClientTopologyInfo(String cacheName) {
      return getCacheInfo(cacheName).getClientTopologyRef().get();
   }

   public ChannelHandler getChannelHandler() {
      return channelHandler;
   }

   /**
    * Whether the given cache can use per node primary owner near cache listeners.
    *
    * @param cacheName the cache to check. Eligibility is decided from the intelligence that cache is effectively
    *                  using, not from the configured one: {@link ClientIntelligence#AUTO} is hash aware until it
    *                  degrades, and a cache that has degraded to {@link ClientIntelligence#BASIC} is not eligible
    *                  even though its neighbours on the same client may still be.
    */
   public boolean isPrimaryNearCacheListenerSupported(String cacheName) {
      if (getClientIntelligence(cacheName) != ClientIntelligence.HASH_DISTRIBUTION_AWARE) {
         return false;
      }
      // If any connected channel has explicitly negotiated an older protocol version that does not support
      // primary near cache listeners (e.g. Hot Rod 4.1 during a rolling upgrade), the mode is unavailable.
      // Channels whose codec is null have not yet completed the handshake and are treated as neutral:
      // they do not disqualify primary mode on their own, but at least one connected (non-null) channel
      // must be present.
      Collection<OperationChannel> channels = channelHandler.getChannels();
      boolean anyConnected = false;
      for (OperationChannel ch : channels) {
         Codec codec = ch.codec;
         if (codec != null) {
            if (!codec.isPrimaryNearCacheListenerSupported()) {
               return false; // explicit older-protocol server present
            }
            anyConnected = true;
         }
      }
      return anyConnected;
   }

   public Map<SocketAddress, IntSet> getPrimarySegmentsByAddress(String cacheName) {
      CacheInfo cacheInfo = getCacheInfo(cacheName);
      return cacheInfo != null ? cacheInfo.getPrimarySegments() : null;
   }

   /**
    * Registers a listener that is notified whenever any channel's protocol codec is negotiated or changed, and
    * whenever {@link ClientIntelligence#AUTO} degrades a cache to {@link ClientIntelligence#BASIC}. Both can make a
    * cache ineligible for primary owner near cache listeners, see {@link #isPrimaryNearCacheListenerSupported(String)}.
    */
   public void addCodecChangeListener(Runnable listener) {
      codecChangeListeners.add(listener);
   }

   public void removeCodecChangeListener(Runnable listener) {
      codecChangeListeners.remove(listener);
   }

   /**
    * Called by {@link org.infinispan.client.hotrod.impl.transport.netty.HeaderDecoder} whenever a channel
    * finishes protocol negotiation and its codec is set, and after {@link ClientIntelligence#AUTO} degrades a cache.
    */
   public void notifyCodecChanged() {
      for (Runnable listener : codecChangeListeners) {
         try {
            listener.run();
         } catch (Throwable t) {
            log.errorNotifyingCodecChangeListener(t);
         }
      }
   }

   public void addTopologyListener(String cacheName, NearCacheTopologyListener listener) {
      primaryTopologyTracker.addListener(cacheName, listener);
   }

   public void removeTopologyListener(String cacheName, NearCacheTopologyListener listener) {
      primaryTopologyTracker.removeListener(cacheName, listener);
   }

   /**
    * Runs the action with the latest accepted topology, serialized with the topology updates and the notification of
    * their listeners. State derived from the topology by the action can't be overwritten by an older snapshot.
    */
   public <T> T withLatestTopology(String cacheName, Function<CacheInfo, T> action) {
      return primaryTopologyTracker.withLatestTopology(cacheName, action);
   }

   void notifyPrimaryChange(String cacheName, BitSet changedSegments) {
      notifyTopologyListeners(cacheName, listener -> listener.primaryOwnersChanged(changedSegments));
   }

   public Collection<InetSocketAddress> getServers() {
      long stamp = lock.readLock();
      try {
         return topologyInfo.getAllServers();
      } finally {
         lock.unlockRead(stamp);
      }
   }

   @GuardedBy("lock")
   private boolean fromPreviousAge(HotRodOperation<?> operation) {
      return priorAgeOperations != null && priorAgeOperations.contains(operation);
   }

   /** Returns whether the channel still belongs to the current connection for its server. */
   public boolean isCurrentChannel(Channel channel) {
      OperationChannel current = channelHandler.getChannelForAddress(ChannelRecord.of(channel));
      return channel.isActive() && current != null && current.getChannel() == channel && current.isAcceptingRequests();
   }

   /** Returns the listener channel once it has supplied an accepted topology snapshot. */
   public CompletionStage<Channel> primaryTopologyReady(String cacheName, Channel channel) {
      return primaryTopologyTracker.primaryTopologyReady(cacheName, channel);
   }

   /** Applies a sequenced listener push from a current connection. */
   public void updatePrimaryTopology(String cacheName, Channel channel, int sequence, int baseSequence,
                                    BitSet changedSegments, int topologyHash,
                                    InetSocketAddress[] addresses, SocketAddress[][] segmentOwners,
                                    short hashFunctionVersion) {
      primaryTopologyTracker.updatePrimaryTopology(cacheName, channel, sequence, baseSequence, changedSegments,
            topologyHash, addresses, segmentOwners, hashFunctionVersion);
   }

   /** Removes ordering state for a closed socket and resumes pending snapshots. */
   public void retirePrimaryChannel(Channel channel) {
      primaryTopologyTracker.retirePrimaryChannel(channel);
   }

   // Called with the primary topology tracker monitor held; retirement also requires the topology write lock.
   void closeExcludedChannels(String cacheName, InetSocketAddress[] addresses) {
      Set<SocketAddress> members = new HashSet<>(Arrays.asList(addresses));
      // Collected first as getCacheInfo acquires the read lock, which can't be taken while holding the write lock
      List<SocketAddress> excluded = new ArrayList<>();
      for (SocketAddress server : getCacheInfo(cacheName).getServers()) {
         if (!members.contains(server)) {
            excluded.add(server);
         }
      }
      if (!excluded.isEmpty()) {
         // gracefulCloseChannel can only be invoked while holding the write lock
         long stamp = lock.writeLock();
         try {
            excluded.forEach(this::gracefulCloseChannel);
         } finally {
            lock.unlockWrite(stamp);
         }
      }
   }

   /** Processes response headers only from a current socket, retiring sockets excluded by a replacement server. */
   public void updateTopology(String cacheName, HotRodOperation<?> operation, int responseTopologyId,
                              InetSocketAddress[] addresses, SocketAddress[][] segmentOwners,
                              short hashFunctionVersion, Channel source) {
      primaryTopologyTracker.updateTopology(cacheName, operation, responseTopologyId, addresses, segmentOwners,
            hashFunctionVersion, source);
   }

   public void updateTopology(String cacheName, HotRodOperation<?> operation, int responseTopologyId,
                              InetSocketAddress[] addresses, SocketAddress[][] segmentOwners, short hashFunctionVersion) {
      primaryTopologyTracker.updateTopology(cacheName, operation, responseTopologyId, addresses, segmentOwners,
            hashFunctionVersion);
   }

   // The tracker monitor remains held through topology publication and listener notification.
   boolean applyTopology(String cacheName, HotRodOperation<?> operation, int responseTopologyId,
                         InetSocketAddress[] addresses, SocketAddress[][] segmentOwners, short hashFunctionVersion,
                         Runnable fence) {
      CacheInfo oldCacheInfo;
      CacheInfo newCacheInfo;
      long stamp = lock.writeLock();
      try {
         oldCacheInfo = topologyInfo.getCacheInfo(cacheName);
         assert oldCacheInfo != null : "The cache info must exist before receiving a topology update";
         if (priorAgeOperations != null) {
            return false;
         }
         if (fence != null) {
            // Under the write lock, so a read can't pair the fenced epochs with the owners they replace
            fence.run();
         }

         // Only accept the update if it's from the current age and differs from the current topology. The ID is
         // opaque here and never compared numerically: it may be a consistent hash identity, or reset after a
         // full cluster restart (ISPN-13813). Ordering is enforced by the sequence of primary listener pushes,
         // and response headers (operation != null) are ignored while such a sequence is established.
         boolean topologyChanged = responseTopologyId != oldCacheInfo.getTopologyId();
         if (!topologyChanged && operation == null && hashFunctionVersion >= 0) {
            // A sequenced push is authoritative even when different owners have the same topology hash.
            topologyChanged = !(oldCacheInfo.getConsistentHash() instanceof SegmentConsistentHash previousHash)
                  || !Arrays.deepEquals(previousHash.getSegmentOwners(), segmentOwners)
                  || !oldCacheInfo.getServers().equals(Arrays.asList(addresses));
         }
         if (operation == null && !topologyChanged) {
            // An accepted sequenced push that doesn't change the owners still lets listeners reconcile
            newCacheInfo = oldCacheInfo;
         } else if (topologyChanged) {
            List<InetSocketAddress> addressList = Arrays.asList(addresses);
            // We don't track topology ages anymore as a number
            HOTROD.newTopology(responseTopologyId, -1, addresses.length, addressList);
            if (hashFunctionVersion >= 0) {
               SegmentConsistentHash consistentHash =
                     createConsistentHash(segmentOwners, hashFunctionVersion, oldCacheInfo.getCacheName());
               newCacheInfo = oldCacheInfo.withNewHash(responseTopologyId, addressList,
                     consistentHash, segmentOwners.length);
            } else {
               newCacheInfo = oldCacheInfo.withNewServers(responseTopologyId, addressList);
            }
            notifyTopologyListeners(cacheName, listener -> listener.beforeTopologyUpdate(oldCacheInfo, newCacheInfo));
            updateCacheInfo(cacheName, newCacheInfo);
         } else {
            if (log.isTraceEnabled())
               log.tracef("[%s] Ignoring outdated topology: topology id = %s, previous topology age = %s, servers = %s",
                     oldCacheInfo.getCacheName(), responseTopologyId, fromPreviousAge(operation),
                     Arrays.toString(addresses));
            return true;
         }
      } finally {
         lock.unlockWrite(stamp);
      }
      // Notify topology listeners outside the lock. onTopologyUpdate callbacks need to read cache info
      // (e.g. getBalancer, getCacheInfo) which acquire the read lock. Invoking them inside the write
      // lock would cause a self-deadlock because StampedLock is not reentrant.
      notifyTopologyListeners(cacheName, listener -> listener.afterTopologyUpdate(oldCacheInfo, newCacheInfo));
      return true;
   }

   private void notifyTopologyListeners(String cacheName, Consumer<NearCacheTopologyListener> action) {
      for (NearCacheTopologyListener listener : primaryTopologyTracker.listeners(cacheName)) {
         try {
            action.accept(listener);
         } catch (Throwable t) {
            log.errorNotifyingTopologyListener(cacheName, t);
         }
      }
   }

   private SegmentConsistentHash createConsistentHash(SocketAddress[][] segmentOwners, short hashFunctionVersion,
                                                      String cacheNameString) {
      if (log.isTraceEnabled()) {
         if (hashFunctionVersion == 0)
            log.tracef("[%s] Not using a consistent hash function (hash function version == 0).",
                  cacheNameString);
         else
            log.tracef("[%s] Updating client hash function with %s number of segments",
                  cacheNameString, segmentOwners.length);
      }
      return topologyInfo.createConsistentHash(hashFunctionVersion, segmentOwners);
   }

   @GuardedBy("lock")
   protected void updateCacheInfo(String cacheName, CacheInfo newCacheInfo) {
      List<InetSocketAddress> newServers = newCacheInfo.getServers();
      CacheInfo oldCacheInfo = topologyInfo.getCacheInfo(cacheName);
      List<InetSocketAddress> oldServers = oldCacheInfo.getServers();
      Set<SocketAddress> addedServers = new HashSet<>(newServers);
      oldServers.forEach(addedServers::remove);
      Set<SocketAddress> removedServers = new HashSet<>(oldServers);
      newServers.forEach(removedServers::remove);
      if (log.isTraceEnabled()) {
         String cacheNameString = newCacheInfo.getCacheName();
         log.tracef("[%s] Current list: %s", cacheNameString, oldServers);
         log.tracef("[%s] New list: %s", cacheNameString, newServers);
         log.tracef("[%s] Added servers: %s", cacheNameString, addedServers);
         log.tracef("[%s] Removed servers: %s", cacheNameString, removedServers);
      }

      // First add new servers. For servers that went down, the returned transport will fail for now
      for (SocketAddress server : addedServers) {
         HOTROD.newServerAdded(server);
         // We don't wait for server to connect as it will just enqueue as needed
         channelHandler.startChannelIfNeeded(server);
      }

      // Then update the server list for new operations
      topologyInfo.updateCacheInfo(cacheName, oldCacheInfo, newCacheInfo);

      // And finally remove the failed servers
      for (SocketAddress server : removedServers) {
         HOTROD.removingServer(server);
         connectionFailedServers.remove(server);
         gracefulCloseChannel(server);
      }
   }

   private void trySwitchCluster() {
      int ageBeforeSwitch;
      ClusterInfo cluster;
      long stamp = lock.writeLock();
      try {
         ageBeforeSwitch = topologyInfo.getTopologyAge();
         cluster = topologyInfo.getCluster();
         if (clusterSwitchStage != null) {
            if (log.isTraceEnabled())
               log.trace("Cluster switch is already in progress");
            return;
         }

         clusterSwitchStage = new CompletableFuture<>();
      } finally {
         lock.unlockWrite(stamp);
      }

      checkServersAlive(cluster.getInitialServers())
            .thenCompose(alive -> {
               if (alive) {
                  // The live check removed the server from failedServers when it established a connection
                  if (log.isTraceEnabled()) log.tracef("Cluster %s is still alive, not switching", cluster);
                  return CompletableFuture.completedFuture(null);
               }

               if (log.isTraceEnabled())
                  log.tracef("Trying to switch cluster away from '%s'", cluster.getName());
               return findLiveCluster(cluster, ageBeforeSwitch);
            })
            .thenAccept(newCluster -> {
               if (newCluster != null) {
                  automaticSwitchToCluster(newCluster, cluster, ageBeforeSwitch);
               }
            })
            .whenComplete((__, t) -> completeClusterSwitch());
   }

   private CompletionStage<Boolean> checkServersAlive(Collection<InetSocketAddress> servers) {
      if (servers.isEmpty())
         return CompletableFuture.completedFuture(false);

      AtomicInteger remainingResponses = new AtomicInteger(servers.size());
      CompletableFuture<Boolean> allFuture = new CompletableFuture<>();
      for (SocketAddress server : servers) {
         executeOnSingleAddress(new NoCachePingOperation(), server).whenComplete((result, throwable) -> {
            if (throwable != null) {
               if (log.isTraceEnabled()) {
                  log.tracef(throwable, "Error checking whether this server is alive: %s", server);
               }
               if (remainingResponses.decrementAndGet() == 0) {
                  allFuture.complete(false);
               }
            } else {
               // One successful response is enough to be able to switch to this cluster
               log.tracef("Ping to server %s succeeded", server);
               allFuture.complete(true);
            }
         });
      }
      return allFuture;
   }

   private CompletionStage<ClusterInfo> findLiveCluster(ClusterInfo failedCluster, int ageBeforeSwitch) {
      List<ClusterInfo> candidateClusters = new ArrayList<>();
      for (ClusterInfo cluster : clusters) {
         String clusterName = cluster.getName();
         if (!clusterName.equals(failedCluster.getName()))
            candidateClusters.add(cluster);
      }

      Iterator<ClusterInfo> clusterIterator = candidateClusters.iterator();
      return findLiveCluster0(false, null, clusterIterator, ageBeforeSwitch);
   }

   private CompletionStage<ClusterInfo> findLiveCluster0(boolean alive, ClusterInfo testedCluster,
                                                         Iterator<ClusterInfo> clusterIterator, int ageBeforeSwitch) {
      long stamp = lock.writeLock();
      try {
         if (clusterSwitchStage == null || topologyInfo.getTopologyAge() != ageBeforeSwitch) {
            log.debugf("Cluster switch already completed by another thread, bailing out");
            return CompletableFuture.completedFuture(null);
         }
      } finally {
         lock.unlockWrite(stamp);
      }

      if (alive) return CompletableFuture.completedFuture(testedCluster);

      if (!clusterIterator.hasNext()) {
         log.debugf("All cluster addresses viewed and none worked: %s", clusters);
         return CompletableFuture.completedFuture(null);
      }
      ClusterInfo nextCluster = clusterIterator.next();
      return checkServersAlive(nextCluster.getInitialServers())
            .thenCompose(aliveNext -> findLiveCluster0(aliveNext, nextCluster, clusterIterator, ageBeforeSwitch));
   }

   private void automaticSwitchToCluster(ClusterInfo newCluster, ClusterInfo failedCluster, int ageBeforeSwitch) {
      long stamp = lock.writeLock();
      try {
         if (clusterSwitchStage == null || priorAgeOperations != null) {
            log.debugf("Cluster switch already completed by another thread, bailing out");
            return;
         }

         log.debugf("Switching to cluster %s, servers: %s",   newCluster.getName(), newCluster.getInitialServers());
         markPendingOperationsAsPriorAge();
         // Close all the failed socket channels
         for (SocketAddress socketAddress : topologyInfo.getAllServers()) {
            closeChannel(socketAddress);
            connectionFailedServers.remove(socketAddress);
         }
         // The new cluster gets a clean slate: a cache degraded on the previous one must be able to degrade again
         // here, and must not stay excluded from the fallback for the lifetime of the client.
         degradedCaches.clear();
         topologyInfo.switchCluster(newCluster);
      } finally {
         lock.unlockWrite(stamp);
      }

      if (!newCluster.getName().equals(DEFAULT_CLUSTER_NAME))
         HOTROD.switchedToCluster(newCluster.getName());
      else
         HOTROD.switchedBackToMainCluster();
   }

   // This method can only be invoked while holding the writeLock - this prevents additional channels being changed
   private void gracefulCloseChannel(SocketAddress server) {
      OperationChannel operationChannel = channelHandler.removeChannel(server);
      if (operationChannel != null) {
         // We have to use the overloaded execute method as we could have a ClientListener operation which
         // would have already been registered so we don't have to use the executeAddListener method
         // We have to submit on the executor as execute acquires the read lock
         operationChannel.drainQueue(hro -> executorService.submit(() -> resubmit(hro, server)));

         // Any left over pending operations are waited on before closing the channel forcibly. If an operation is
         // submitted to the queue (can't be processed as flowable is processed in the event loop) that operation
         // is submitted afterwards on a new channel as above
         operationChannel.pendingOperationFlowable()
               .flatMap(hro -> RxJavaInterop.voidCompletionStageToFlowable(hro.asCompletableFuture()))
               .ignoreElements().doFinally(() -> {
                  log.tracef("Closing channel for %s as previous operations were complete", server);
                  handleRemainingOperations(operationChannel.close(), server, false);
               })
               .subscribe(Functions.EMPTY_ACTION, t -> log.exceptionWhileClosingChannel(operationChannel.getChannel(), t));
      }
   }

   /**
    * Sends an operation queued for a retired channel to a different channel, if it supports retries.
    * Operations bound to a particular owner, such as primary listener registration and removal, fail instead.
    */
   private void resubmit(HotRodOperation<?> operation, SocketAddress server) {
      if (!operation.supportRetry()) {
         operation.asCompletableFuture().completeExceptionally(log.connectionClosed(server, server));
      } else {
         execute(operation, Set.of());
      }
   }

   private void closeChannel(SocketAddress server) {
      List<HotRodOperation<?>> ops = channelHandler.closeChannel(server);
      handleRemainingOperations(ops, server, true);
   }

   private void handleRemainingOperations(List<HotRodOperation<?>> ops, SocketAddress server, boolean force) {
      if (!ops.isEmpty()) {
         // Need to submit on executor as we are currently holding the write lock
         executorService.submit(() -> {
            if (force) {
               TransportException transportException = log.connectionClosed(server, server);
               for (HotRodOperation<?> op : ops) {
                  handleResponse(op, -1, server, null, transportException);
               }
            } else {
               ops.forEach(op -> resubmit(op, server));
            }
         });
      }
   }

   public boolean manualSwitchToCluster(String clusterName) {
      if (clusters.isEmpty()) {
         log.debugf("No alternative clusters configured, so can't switch cluster");
         return false;
      }

      ClusterInfo newCluster = null;
      for (ClusterInfo cluster : clusters) {
         if (cluster.getName().equals(clusterName))
            newCluster = cluster;
      }
      if (newCluster == null) {
         log.debugf("Cluster named %s does not exist in the configuration", clusterName);
         return false;
      }

      long stamp = lock.writeLock();
      boolean shouldComplete = false;
      try {
         if (clusterSwitchStage != null) {
            log.debugf("Another cluster switch is already in progress, overriding it");
            shouldComplete = true;
         }
         log.debugf("Switching to cluster %s, servers: %s", clusterName, newCluster.getInitialServers());
         markPendingOperationsAsPriorAge();
         // See above: degradation state belongs to the cluster it was observed on.
         degradedCaches.clear();
         topologyInfo.switchCluster(newCluster);
      } finally {
         lock.unlockWrite(stamp);
      }

      if (!clusterName.equals(DEFAULT_CLUSTER_NAME))
         HOTROD.manuallySwitchedToCluster(clusterName);
      else
         HOTROD.manuallySwitchedBackToMainCluster();

      if (shouldComplete) {
         completeClusterSwitch();
      }
      return true;
   }

   @GuardedBy("lock")
   private void markPendingOperationsAsPriorAge() {
      Set<HotRodOperation<?>> set;
      // TODO: this has a window where if a command is about to be dispatched and then a new topology age is installed
      // that that command may not be found and flagged as from the old topology
      if (this.priorAgeOperations == null) {
         set = ConcurrentHashMap.newKeySet();
         this.priorAgeOperations = set;
      } else {
         set = this.priorAgeOperations;
      }
      var endPlaceholder = NoHotRodOperation.instance();
      set.add(endPlaceholder);
      channelHandler.pendingOperationFlowable()
            .concatMapCompletable(op -> {
               set.add(op);
               return Completable.fromCompletionStage(op.asCompletableFuture()
                     .whenComplete((___, t) -> set.remove(op)));
            })
            .subscribe(() -> {
               if (set.isEmpty()) {
                  long stamp = lock.writeLock();
                  try {
                     this.priorAgeOperations = null;
                  } finally {
                     lock.unlockWrite(stamp);
                  }
               }
            }, t -> log.fatal("Problem occurred while configuring prior age operations for cluster failover", t));
      set.remove(endPlaceholder);
      if (set.isEmpty()) {
         this.priorAgeOperations = null;
      }
   }

   private void completeClusterSwitch() {
      CompletableFuture<Void> localStage;
      long stamp = lock.writeLock();
      try {
         localStage = this.clusterSwitchStage;
         this.clusterSwitchStage = null;
      } finally {
         lock.unlockWrite(stamp);
      }

      // An automatic cluster switch could be cancelled by a manual switch,
      // and a manual cluster switch would not have a stage to begin with
      if (localStage != null) {
         localStage.complete(null);
      }
   }

   /**
    * This method is called back whenever an operation is completed either through success (null Throwable)
    * or through exception/error (non-null Throwable)
    * @param op the operation that completed
    * @param messageId the id of the message when sent
    * @param channel the channel that performed the operation
    * @param returnValue the return value for the operation (may be null)
    * @param t the throwable, which, if a problem was encountered will be not null, otherwise null
    * @param <E> the operation result type
    */
   public <E> void handleResponse(HotRodOperation<E> op, long messageId, Channel channel, E returnValue, Throwable t) {
      handleResponse(op, messageId, ChannelRecord.of(channel), returnValue, t);
   }

   public <E> void handleResponse(HotRodOperation<E> op, long messageId, SocketAddress unresolvedAddress, E returnValue, Throwable t) {
      if (log.isTraceEnabled()) {
         log.tracef("Completing message %d op %s with value %s or exception %s", messageId, op,
               org.infinispan.commons.util.Util.toStr(returnValue), t);
      }
      if (t != null) {
         RetryingHotRodOperation<?> retryOp = checkException(t, unresolvedAddress, op);
         if (retryOp != null) {
            if (op instanceof AddClientListenerOperation aclo) {
               logAndRetryOrFail(t, retryOp, aclo);
            } else {
               logAndRetryOrFail(t, retryOp);
            }
         }
      } else {
         op.asCompletableFuture().complete(returnValue);
      }
   }

   private void addListener(SocketAddress sa, byte[] listenerId) {
      OperationChannel operationChannel = channelHandler.getChannelForAddress(sa);
      if (operationChannel == null) {
         throw new IllegalStateException("Channel is not running for address " + sa);
      }
      HeaderDecoder headerDecoder = (HeaderDecoder) operationChannel.getChannel().pipeline().get(HeaderDecoder.NAME);
      headerDecoder.addListener(listenerId);
   }

   public void removeListener(SocketAddress sa, byte[] listenerId) {
      OperationChannel operationChannel = channelHandler.getChannelForAddress(sa);
      if (operationChannel != null) {
         HeaderDecoder headerDecoder = (HeaderDecoder) operationChannel.getChannel().pipeline().get(HeaderDecoder.NAME);
         headerDecoder.removeListener(listenerId);
      }
   }

   public SocketAddress unresolvedAddressForChannel(Channel c) {
      return ChannelRecord.of(c);
   }

   static class RetryingHotRodOperation<T> extends DelegatingHotRodOperation<T> {
      private final Set<SocketAddress> failedServers;
      private int retryCount;

      static <T> RetryingHotRodOperation<T> retryingOp(HotRodOperation<T> op) {
         if (op instanceof RetryingHotRodOperation<T> operation) {
            return operation;
         }
         return new RetryingHotRodOperation<>(op);
      }

      RetryingHotRodOperation(HotRodOperation<T> op) {
         super(op);

         this.failedServers = new HashSet<>();
      }

      void addFailedServer(SocketAddress socketAddress) {
         failedServers.add(socketAddress);
      }

      int incrementRetry() {
         return ++retryCount;
      }

      public Set<SocketAddress> getFailedServers() {
         return failedServers;
      }
   }

   private RetryingHotRodOperation<?> checkException(Throwable cause, SocketAddress unresolvedAddress, HotRodOperation<?> op) {
      while (cause instanceof DecoderException && cause.getCause() != null) {
         cause = cause.getCause();
      }
      if (!op.supportRetry() || isServerError(cause) &&
            // Server can throw this when it is shutting down, just retry in next block
            ! (cause instanceof RemoteIllegalLifecycleStateException
                  || cause instanceof RemoteNodeSuspectException)) {
         op.asCompletableFuture().completeExceptionally(cause);
         return null;
      } else {
         if (Thread.interrupted()) {
            InterruptedException e = new InterruptedException();
            e.addSuppressed(cause);
            op.asCompletableFuture().completeExceptionally(e);
            return null;
         }
         var retrying = RetryingHotRodOperation.retryingOp(op);
         if (unresolvedAddress != null) {
            retrying.addFailedServer(unresolvedAddress);
         }
         return retrying;
      }
   }

   protected final boolean isServerError(Throwable t) {
      return t instanceof HotRodClientException && ((HotRodClientException) t).isServerError();
   }

   protected void logAndRetryOrFail(Throwable t, RetryingHotRodOperation<?> op) {
      if (canRetry(t, op)) {
         execute(op, op.getFailedServers());
      }
   }

   protected void logAndRetryOrFail(Throwable t, RetryingHotRodOperation<?> op, AddClientListenerOperation aclo) {
      if (canRetry(t, op)) {
         FailoverRequestBalancingStrategy balancer = getBalancer(op.getCacheName());
         SocketAddress sa = balancer.nextServer(op.getFailedServers());
         if (connectionFailedServers.contains(sa)) {
            sa = balancer.nextServer(op.getFailedServers());
         }
         for (SocketAddress failed : op.getFailedServers()) {
            clientListenerNotifier.removeAddress(aclo.listenerId, failed);
         }
         clientListenerNotifier.addDispatcher(aclo.listenerId, sa, aclo,
               (id, op1) -> ClientEventDispatcher.create(op1, () -> {/* TODO s*/}));
         executeOnSingleAddress(op, sa);
      }
   }

   protected boolean canRetry(Throwable t, RetryingHotRodOperation<?> op) {
      int retryAttempt = op.incrementRetry();
      if (retryAttempt <= maxRetries) {
         if (log.isTraceEnabled()) {
            log.tracef(t, "Exception encountered in %s. Retry %d out of %d", this, retryAttempt, maxRetries);
         }
         totalRetriesMetric.increment();
         retryCounter.incrementAndGet();
         op.reset();
         return true;
      } else {
         HOTROD.exceptionAndNoRetriesLeft(retryAttempt, maxRetries, t);
         op.asCompletableFuture().completeExceptionally(t);
         return false;
      }
   }

   public void handleConnectionFailure(OperationChannel operationChannel, Throwable t) {
      if (t != null) {
         boolean allInitialServersFailed;
         boolean degraded = false;
         long stamp = lock.writeLock();
         try {
            connectionFailedServers.add(operationChannel.getAddress());
            allInitialServersFailed = connectionFailedServers.containsAll(topologyInfo.getCluster().getInitialServers());
            if (log.isTraceEnabled())
               log.tracef("Connection attempt failed, we now have %d servers with no established connections: %s",
                     connectionFailedServers.size(), connectionFailedServers);
            if (!allInitialServersFailed || clusters.isEmpty()) {
               degraded = resetCachesWithFailedServers();
            }
         } finally {
            lock.unlockWrite(stamp);
         }

         // A cache that AUTO just degraded to BASIC is no longer eligible for primary owner near cache listeners.
         // Have the near caches re-evaluate now instead of waiting for some channel to negotiate a codec, and do it
         // outside the lock, as the listeners read the cache info.
         if (degraded) {
            notifyCodecChanged();
         }

         if (allInitialServersFailed && !clusters.isEmpty()) {
            trySwitchCluster();
         }

         // Channel will not be set on the operationChannel if it didn't connect properly
         handleChannelFailure(operationChannel, t);
      } else {
         SocketAddress unresolvedAddress = operationChannel.getAddress();
         ChannelRecord.set(operationChannel.getChannel(), unresolvedAddress);
         // Take the lock so that the removal is ordered against resetCachesWithFailedServers, which reads the whole
         // set while deciding whether a cache has lost every server. AUTO degradation is not undone afterwards, so
         // it should not be decided from a view in which this server still looks unreachable.
         long stamp = lock.writeLock();
         try {
            connectionFailedServers.remove(unresolvedAddress);
         } finally {
            lock.unlockWrite(stamp);
         }
         log.tracef("OperationChannel connected: %s", operationChannel);
      }
   }

   /**
    * The servers a cache should route to once AUTO has degraded it to BASIC.
    * <p>
    * The configured seeds are kept so that they are retried when they come back, but they are not enough on their
    * own: when the only seed is the node that just died and the client had already discovered a reachable peer from
    * the topology, replacing the cache's servers with the seed alone would strand the client on a dead address.
    * Reachable discovered endpoints are therefore kept, and come first so that BASIC has somewhere to route
    * immediately.
    * </p>
    */
   @GuardedBy("lock")
   private List<InetSocketAddress> basicRoutingServers(CacheInfo cacheInfo) {
      List<InetSocketAddress> initialServers = topologyInfo.getCluster().getInitialServers();
      if (initialServers.stream().anyMatch(server -> !connectionFailedServers.contains(server))) {
         return initialServers;
      }
      List<InetSocketAddress> reachable = cacheInfo.getServers().stream()
            .filter(server -> !connectionFailedServers.contains(server))
            .filter(server -> !initialServers.contains(server))
            .toList();
      if (reachable.isEmpty()) {
         return initialServers;
      }
      List<InetSocketAddress> servers = new ArrayList<>(reachable.size() + initialServers.size());
      servers.addAll(reachable);
      servers.addAll(initialServers);
      return servers;
   }

   /**
    * @return {@code true} if a cache was degraded from {@link ClientIntelligence#AUTO} to
    *         {@link ClientIntelligence#BASIC}, so that the caller can notify the near caches once the lock is released.
    */
   @GuardedBy("lock")
   private boolean resetCachesWithFailedServers() {
      List<String> failedCaches = new ArrayList<>();
      List<String> cachesToDegrade = new ArrayList<>();
      ClusterInfo cluster = topologyInfo.getCluster();
      ClientIntelligence configuredIntelligence = cluster.getIntelligence();

      topologyInfo.forEachCache((cacheNameBytes, cacheInfo) -> {
         List<InetSocketAddress> cacheServers = cacheInfo.getServers();
         boolean canReset = !cacheServers.equals(cluster.getInitialServers()) || cacheInfo.getTopologyId() > 0;
         if (!canReset) {
            return;
         }
         if (connectionFailedServers.containsAll(cacheServers)) {
            failedCaches.add(cacheInfo.getCacheName());
         }
         // AUTO degrades as soon as any of the topology servers is unreachable rather than waiting for all of them:
         // the deployments it exists for, NAT and containers, advertise addresses which never answer, while the
         // configured ones keep working, so the cache would otherwise stay hash aware and keep routing into a hole.
         boolean anyServerFailed = cacheServers.stream().anyMatch(connectionFailedServers::contains);
         if (anyServerFailed && configuredIntelligence == ClientIntelligence.AUTO
               && !degradedCaches.contains(cacheInfo.getCacheName())) {
            cachesToDegrade.add(cacheInfo.getCacheName());
         }
      });

      // Degrade caches from AUTO to BASIC if topology connections failed
      if (!cachesToDegrade.isEmpty()) {
         // Mark pending operations as from the prior age so their topology responses are rejected after degradation.
         // This prevents late topology responses from restoring the failed servers we're abandoning.
         markPendingOperationsAsPriorAge();
         // A cache name is caller supplied, so escape the line breaks it may carry rather than let it forge log entries
         HOTROD.degradingToBasicIntelligence(cachesToDegrade.stream()
               .map(name -> name.replace("\r", "\\r").replace("\n", "\\n"))
               .toList());
         for (String cacheName : cachesToDegrade) {
            degradedCaches.add(cacheName);
            CacheInfo oldCacheInfo = topologyInfo.getCacheInfo(cacheName);
            CacheInfo newCacheInfo = oldCacheInfo.withNewServers(
                  HotRodConstants.DEFAULT_CACHE_TOPOLOGY,
                  basicRoutingServers(oldCacheInfo),
                  ClientIntelligence.BASIC);
            // Go through the dispatcher rather than straight to the topology, so that the channels of the
            // topology servers we are abandoning are closed and their failure records cleared.
            updateCacheInfo(cacheName, newCacheInfo);
         }
      }

      // Reset non-AUTO caches to initial server list
      List<String> cachesToReset = new ArrayList<>(failedCaches);
      cachesToReset.removeAll(cachesToDegrade);
      if (!cachesToReset.isEmpty()) {
         HOTROD.revertCacheToInitialServerList(cachesToReset);
         for (String cacheName : cachesToReset) {
            topologyInfo.reset(cacheName);
         }
      }
      return !cachesToDegrade.isEmpty();
   }

   public void handleChannelFailure(Channel channel, Throwable t) {
      assert channel.eventLoop().inEventLoop();
      if (!isRunning) {
         log.tracef("Dispatcher is not running, ignoring received exception: %s", t);
         return;
      }
      SocketAddress unresolved = ChannelRecord.of(channel);
      OperationChannel operationChannel = channelHandler.getChannelForAddress(unresolved);
      // If you have multiple requests that create new connections and remove them (when default hostname doesn't
      // match server hostname) then it will close the original channel. In this case we could have multiple channels
      // for the same default hostname so only treat the failure if it matches
      if (operationChannel != null && operationChannel.getChannel() == channel) {
         handleChannelFailure(operationChannel, t);
      }
   }

   private void handleChannelFailure(OperationChannel operationChannel, Throwable t) {
      Iterable<HotRodOperation<?>> ops = operationChannel.reconnect(t);
      for (HotRodOperation<?> op : ops) {
         handleResponse(op, -1, operationChannel.getAddress(), null, t);
      }
   }

   public String getCurrentClusterName() {
      return getClusterInfo().getName();
   }

   public long getRetries() {
      return retryCounter.get();
   }

   public ConsistentHash getConsistentHash(String cacheName) {
      return getCacheInfo(cacheName).getConsistentHash();
   }

   public int getTopologyId(String cacheName) {
      return getCacheInfo(cacheName).getTopologyId();
   }

   public List<InetSocketAddress> getServers(String cacheName) {
      long stamp = lock.readLock();
      try {
         return topologyInfo.getServers(cacheName);
      } finally {
         lock.unlockRead(stamp);
      }
   }

   public void addCacheTopologyInfoIfAbsent(String cacheName) {
      topologyInfo.getOrCreateCacheInfo(cacheName);
   }

   public ExecutorService getExecutorService() {
      return executorService;
   }

   public Set<SocketAddress> getConnectionFailedServers() {
      return connectionFailedServers;
   }

   public <T> T await(CompletionStage<T> cs) {
      return Util.await(cs, awaitTimeout);
   }
}
