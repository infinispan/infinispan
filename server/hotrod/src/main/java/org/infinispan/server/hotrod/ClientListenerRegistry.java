package org.infinispan.server.hotrod;

import static org.infinispan.commons.dataconversion.MediaType.APPLICATION_OBJECT;

import java.lang.annotation.Annotation;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.infinispan.AdvancedCache;
import org.infinispan.Cache;
import org.infinispan.commons.IllegalLifecycleStateException;
import org.infinispan.commons.dataconversion.MediaType;
import org.infinispan.commons.dataconversion.TranscoderMarshallerAdapter;
import org.infinispan.commons.marshall.Marshaller;
import org.infinispan.commons.marshall.WrappedByteArray;
import org.infinispan.commons.util.BloomFilter;
import org.infinispan.commons.util.Util;
import org.infinispan.commons.util.concurrent.CompletableFutures;
import org.infinispan.container.versioning.NumericVersion;
import org.infinispan.distribution.ch.ConsistentHash;
import org.infinispan.marshall.core.EncoderRegistry;
import org.infinispan.metadata.Metadata;
import org.infinispan.notifications.Listener;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryCreated;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryExpired;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryModified;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryRemoved;
import org.infinispan.notifications.cachelistener.annotation.TopologyChanged;
import org.infinispan.notifications.cachelistener.event.CacheEntryCreatedEvent;
import org.infinispan.notifications.cachelistener.event.CacheEntryEvent;
import org.infinispan.notifications.cachelistener.event.CacheEntryModifiedEvent;
import org.infinispan.notifications.cachelistener.event.CacheEntryRemovedEvent;
import org.infinispan.notifications.cachelistener.event.TopologyChangedEvent;
import org.infinispan.notifications.cachelistener.filter.CacheEventConverter;
import org.infinispan.notifications.cachelistener.filter.CacheEventConverterFactory;
import org.infinispan.notifications.cachelistener.filter.CacheEventFilter;
import org.infinispan.notifications.cachelistener.filter.CacheEventFilterConverter;
import org.infinispan.notifications.cachelistener.filter.CacheEventFilterConverterFactory;
import org.infinispan.notifications.cachelistener.filter.CacheEventFilterFactory;
import org.infinispan.notifications.cachelistener.filter.KeyValueFilterConverterAsCacheEventFilterConverter;
import org.infinispan.remoting.transport.Address;
import org.infinispan.security.actions.SecurityActions;
import org.infinispan.server.hotrod.configuration.HotRodServerConfiguration;
import org.infinispan.server.hotrod.logging.Log;
import org.infinispan.util.KeyValuePair;
import org.infinispan.util.concurrent.locks.LockManager;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;

/**
 * @author Galder Zamarreño
 */
class ClientListenerRegistry {
   private final EncoderRegistry encoderRegistry;
   private final HotRodServerConfiguration configuration;
   private final Executor blockingExecutor;
   volatile int highWaterMark;
   volatile int lowWaterMark;
   volatile int maxSize;

   ClientListenerRegistry(EncoderRegistry encoderRegistry, HotRodServerConfiguration configuration,
                          Executor blockingExecutor) {
      this.encoderRegistry = encoderRegistry;
      this.configuration = configuration;
      this.blockingExecutor = blockingExecutor;
      this.highWaterMark = configuration.listenerBackpressureHighWatermark();
      this.lowWaterMark = configuration.listenerBackpressureLowWatermark();
      this.maxSize = configuration.listenerMaxQueueSize();
      configuration.attributes().attribute(HotRodServerConfiguration.LISTENER_BACKPRESSURE_HIGH_WATERMARK)
            .addListener((a, old) -> {
               highWaterMark = a.get();
               unblockCommands();
            });
      configuration.attributes().attribute(HotRodServerConfiguration.LISTENER_BACKPRESSURE_LOW_WATERMARK)
            .addListener((a, old) -> {
               lowWaterMark = a.get();
               unblockCommands();
            });
      configuration.attributes().attribute(HotRodServerConfiguration.LISTENER_MAX_QUEUE_SIZE)
            .addListener((a, old) -> {
               maxSize = a.get();
               unblockCommands();
            });
   }

   private static final Log log = Log.getLog(ClientListenerRegistry.class);

   private final ConcurrentMap<WrappedByteArray, Object> eventSenders = new ConcurrentHashMap<>();
   private final ConcurrentMap<String, CacheEventFilterFactory> cacheEventFilterFactories = new ConcurrentHashMap<>(4, 0.9f, 16);
   private final ConcurrentMap<String, CacheEventConverterFactory> cacheEventConverterFactories = new ConcurrentHashMap<>(4, 0.9f, 16);
   private final ConcurrentMap<String, CacheEventFilterConverterFactory> cacheEventFilterConverterFactories = new ConcurrentHashMap<>(4, 0.9f, 16);

   void unblockCommands() {
      eventSenders.values().forEach(s -> {
         if (s instanceof BaseClientEventSender bces) {
            bces.ch.eventLoop().submit(bces::unblockCommands);
         }
      });
   }

   void setEventMarshaller(Optional<Marshaller> eventMarshaller) {
      eventMarshaller.ifPresent(m -> {
         TranscoderMarshallerAdapter adapter = new TranscoderMarshallerAdapter(m);
         if (encoderRegistry.isConversionSupported(MediaType.APPLICATION_OBJECT, m.mediaType())) {
            log.skippingMarshallerWrapping(m.mediaType().toString());
         } else {
            encoderRegistry.registerTranscoder(adapter);
         }
      });
   }

   void addCacheEventFilterFactory(String name, CacheEventFilterFactory factory) {
      if (factory instanceof CacheEventConverterFactory) {
         throw log.illegalFilterConverterEventFactory(name);
      }
      cacheEventFilterFactories.put(name, factory);
   }

   void removeCacheEventFilterFactory(String name) {
      cacheEventFilterFactories.remove(name);
   }

   void addCacheEventConverterFactory(String name, CacheEventConverterFactory factory) {
      if (factory instanceof CacheEventFilterFactory) {
         throw log.illegalFilterConverterEventFactory(name);
      }
      cacheEventConverterFactories.put(name, factory);
   }

   void removeCacheEventConverterFactory(String name) {
      cacheEventConverterFactories.remove(name);
   }

   void addCacheEventFilterConverterFactory(String name, CacheEventFilterConverterFactory factory) {
      cacheEventFilterConverterFactories.put(name, factory);
   }

   void removeCacheEventFilterConverterFactory(String name) {
      cacheEventFilterConverterFactories.remove(name);
   }

   CompletionStage<Void> addClientListener(Channel ch, HotRodHeader h, byte[] listenerId,
                          AdvancedCache<byte[], byte[]> cache, boolean includeState,
                          String filterFactory, List<byte[]> binaryFilterParams,
                          String converterFactory, List<byte[]> binaryConverterParams,
                          boolean useRawData, int listenerInterests, BloomFilter<byte[]> bloomFilter) {

      CacheEventFilter<byte[], byte[]> filter;
      CacheEventConverter<byte[], byte[], byte[]> converter;
      ClientEventType eventType;

      if (bloomFilter != null) {
         assert filterFactory == null || filterFactory.isEmpty();
         assert converterFactory == null || converterFactory.isEmpty();
         assert !includeState;
         eventType = ClientEventType.createType(false, useRawData, h.version);
         filter = null;
         converter = new KeyValueFilterConverterAsCacheEventFilterConverter<>(HotRodServer.ToEmptyBytesKeyValueFilterConverter.INSTANCE, cache.getKeyDataConversion().getRequestMediaType());
      } else {
         boolean hasFilter = filterFactory != null && !filterFactory.isEmpty();
         boolean hasConverter = converterFactory != null && !converterFactory.isEmpty();
         eventType = ClientEventType.createType(hasConverter, useRawData, h.version);


         if (hasFilter) {
            if (hasConverter) {
               if (filterFactory.equals(converterFactory)) {
                  List<byte[]> binaryParams = binaryFilterParams.isEmpty() ? binaryConverterParams : binaryFilterParams;
                  CacheEventFilterConverter<byte[], byte[], byte[]> filterConverter = getFilterConverter(h.getValueMediaType(),
                        filterFactory, useRawData, binaryParams);
                  filter = filterConverter;
                  converter = filterConverter;
               } else {
                  filter = getFilter(h.getValueMediaType(), filterFactory, useRawData, binaryFilterParams);
                  converter = getConverter(h.getValueMediaType(), converterFactory, useRawData, binaryConverterParams);
               }
            } else {
               filter = getFilter(h.getValueMediaType(), filterFactory, useRawData, binaryFilterParams);
               converter = null;
            }
         } else if (hasConverter) {
            filter = null;
            converter = getConverter(h.getValueMediaType(), converterFactory, useRawData, binaryConverterParams);
         } else {
            filter = null;
            converter = null;
         }
      }
      BaseClientEventSender clientEventSender = getClientEventSender(includeState, ch, h.encoder(), h.version, cache,
                                                                     listenerId, eventType, h.messageId, bloomFilter);

      WrappedByteArray key = new WrappedByteArray(listenerId);
      eventSenders.put(key, clientEventSender);

      CompletionStage<Void> stage;
      try {
         stage = addCacheListener(cache, clientEventSender, filter, converter, listenerInterests, h.version, useRawData);
      } catch (Throwable t) {
         stage = CompletableFuture.failedFuture(t);
      }
      return stage.whenComplete((__, t) -> {
         if (t != null) {
            eventSenders.remove(key, clientEventSender);
         }
      });
   }

   CompletionStage<Void> addPrimaryClientListener(Channel ch, HotRodHeader h, byte[] listenerId,
                                                  AdvancedCache<byte[], byte[]> cache, int listenerInterests,
                                                  BloomFilter<byte[]> bloomFilter,
                                                  Cache<Address, ServerAddress> addressCache) {
      ClientEventType eventType = ClientEventType.createType(false, false, h.version);

      PrimaryStatelessClientEventSender clientEventSender = bloomFilter != null
            ? new BloomAwarePrimaryStatelessClientEventSender(cache, ch, h.encoder(), listenerId, h.version, eventType, bloomFilter, addressCache)
            : new PrimaryStatelessClientEventSender(cache, ch, h.encoder(), listenerId, h.version, eventType, addressCache);

      clientEventSender.init();
      CacheEventConverter<byte[], byte[], byte[]> converter = new KeyValueFilterConverterAsCacheEventFilterConverter<>(
            HotRodServer.ToEmptyBytesKeyValueFilterConverter.INSTANCE, cache.getKeyDataConversion().getRequestMediaType());

      WrappedByteArray key = new WrappedByteArray(listenerId);
      eventSenders.put(key, clientEventSender);
      CompletionStage<Void> stage;
      try {
         stage = addCacheListener(cache, clientEventSender, null, converter, listenerInterests, h.version, false)
               .thenRun(() -> blockingExecutor.execute(clientEventSender::sendCurrentTopology));
      } catch (Throwable t) {
         stage = CompletableFuture.failedFuture(t);
      }
      return stage.whenComplete((__, t) -> {
         if (t != null) {
            eventSenders.remove(key, clientEventSender);
         }
      });
   }

   // Interest bit sent by clients whose listener only handles failover events
   // (@ClientCacheFailover) and no entry events. A dedicated bit keeps the legacy
   // meaning of 0 (all entry events) intact, so a client behaves the same against
   // old and new servers during a rolling upgrade: an old server ignores the
   // unknown bit and registers no entry events for 0x10 alone, instead of all of them.
   static final int FAILOVER_ONLY_INTEREST = 0x10;

   static boolean isFailoverOnly(int listenerInterests) {
      return (listenerInterests & FAILOVER_ONLY_INTEREST) != 0 && (listenerInterests & 0x0f) == 0;
   }

   static Set<Class<? extends Annotation>> listenerFilterAnnotations(int listenerInterests) {
      Set<Class<? extends Annotation>> filterAnnotations = new HashSet<>();
      // 0 keeps its legacy meaning: clients that do not send listenerInterests
      // (pre Hot Rod 2.6) decode as 0 and expect all entry events.
      if (listenerInterests == 0x00) {
         filterAnnotations.addAll(Arrays.asList(
               CacheEntryCreated.class, CacheEntryModified.class,
               CacheEntryRemoved.class, CacheEntryExpired.class));
         return filterAnnotations;
      }
      if ((listenerInterests & 0x01) == 0x01)
         filterAnnotations.add(CacheEntryCreated.class);
      if ((listenerInterests & 0x02) == 0x02)
         filterAnnotations.add(CacheEntryModified.class);
      if ((listenerInterests & 0x04) == 0x04)
         filterAnnotations.add(CacheEntryRemoved.class);
      if ((listenerInterests & 0x08) == 0x08)
         filterAnnotations.add(CacheEntryExpired.class);
      return filterAnnotations;
   }

   private CompletionStage<Void> addCacheListener(AdvancedCache<byte[], byte[]> cache, Object clientEventSender,
                                 CacheEventFilter<byte[], byte[]> filter, CacheEventConverter<byte[], byte[], byte[]> converter,
                                 int listenerInterests, byte version, boolean useRawData) {
      // A failover-only listener has no entry interests: skip registration entirely
      // instead of registering it with an empty annotation set. The event sender is
      // still tracked by the caller, so removal remains a safe no-op.
      if (isFailoverOnly(listenerInterests)) {
         return CompletableFuture.completedFuture(null);
      }
      Set<Class<? extends Annotation>> filterAnnotations = listenerFilterAnnotations(listenerInterests);

      // If no filter or converter are supplied, we can apply a converter so we don't have to return the value - since
      // events will only use the key
      if (converter == null && filter == null) {
         converter = new KeyValueFilterConverterAsCacheEventFilterConverter<>(HotRodServer.ToEmptyBytesKeyValueFilterConverter.INSTANCE);
         // We have to use storage format - otherwise passing converer will force it to change to incorrect format
         return cache.addStorageFormatFilteredListenerAsync(clientEventSender, filter, converter, filterAnnotations);
      } else if (useRawData) {
         return cache.addStorageFormatFilteredListenerAsync(clientEventSender, filter, converter, filterAnnotations);
      } else {
         return cache.addFilteredListenerAsync(clientEventSender, filter, converter, filterAnnotations);
      }
   }

   private CacheEventFilter<byte[], byte[]> getFilter(MediaType requestMedia, String name, Boolean useRawData, List<byte[]> binaryParams) {
      CacheEventFilterFactory factory = findFactory(name, cacheEventFilterFactories, "key/value filter");
      List<?> params = unmarshallParams(requestMedia, binaryParams, useRawData);
      return factory.getFilter(params.toArray());
   }

   private CacheEventConverter<byte[], byte[], byte[]> getConverter(MediaType requestMedia, String name, Boolean useRawData, List<byte[]> binaryParams) {
      CacheEventConverterFactory factory = findFactory(name, cacheEventConverterFactories, "converter");
      List<?> params = unmarshallParams(requestMedia, binaryParams, useRawData);
      return factory.getConverter(params.toArray());
   }

   private CacheEventFilterConverter<byte[], byte[], byte[]> getFilterConverter(MediaType requestMedia, String name, boolean useRawData, List<byte[]> binaryParams) {
      CacheEventFilterConverterFactory factory = findFactory(name, cacheEventFilterConverterFactories, "converter");
      List<?> params = unmarshallParams(requestMedia, binaryParams, useRawData);
      return factory.getFilterConverter(params.toArray());
   }

   private <T> T findFactory(String name, ConcurrentMap<String, T> factories, String factoryType) {

      T factory = factories.get(name);
      if (factory == null) throw log.missingCacheEventFactory(factoryType, name);

      return factory;
   }

   private List<?> unmarshallParams(MediaType requestMedia, List<byte[]> binaryParams, boolean useRawData) {
      if (useRawData) return binaryParams;
      return binaryParams.stream().map(bp -> encoderRegistry.convert(bp, requestMedia, APPLICATION_OBJECT)).collect(Collectors.toList());
   }

   CompletionStage<Boolean> removeClientListener(byte[] listenerId, Cache cache) {
      Object sender = eventSenders.remove(new WrappedByteArray(listenerId));
      if (sender != null) {
         // No permission check needed: Either the client had the LISTEN permission to add the listener,
         // or the listener was never added and removing it is a no-op
         return SecurityActions.removeListenerAsync(cache, sender)
                               .thenCompose(ignore -> CompletableFutures.completedTrue());
      } else return CompletableFutures.completedFalse();
   }

   public void stop() {
      eventSenders.clear();
      cacheEventFilterFactories.clear();
      cacheEventConverterFactories.clear();
   }

   void findAndWriteEvents(Channel channel) {
      // Make sure we write any event in main event loop
      channel.eventLoop().execute(() -> eventSenders.values().forEach(s -> {
         if (s instanceof BaseClientEventSender) {
            BaseClientEventSender bces = (BaseClientEventSender) s;
            if (bces.hasChannel(channel)) bces.writeEventsIfPossible();
         }
      }));
   }

   // Do not make sync=false, instead move cache operation causing
   // listener calls out of the Netty event loop thread
   @Listener(clustered = true, includeCurrentState = true)
   private class StatefulClientEventSender extends BaseClientEventSender {
      private final long messageId;

      StatefulClientEventSender(Cache cache, Channel ch, VersionedEncoder encoder, byte[] listenerId, byte version, ClientEventType targetEventType, long messageId) {
         super(cache, ch, encoder, listenerId, version, targetEventType);
         this.messageId = messageId;
      }

      @Override
      protected long getEventId(CacheEntryEvent event) {
         return event.isCurrentState() ? messageId : 0;
      }
   }

   @Listener(clustered = true)
   private class StatelessClientEventSender extends BaseClientEventSender {

      StatelessClientEventSender(Cache cache, Channel ch, VersionedEncoder encoder, byte[] listenerId, byte version, ClientEventType targetEventType) {
         super(cache, ch, encoder, listenerId, version, targetEventType);
      }
   }

   @Listener(clustered = true)
   private class BloomAwareStatelessClientEventSender extends StatelessClientEventSender {
      private final BloomFilter<byte[]> bloomFilter;

      BloomAwareStatelessClientEventSender(Cache cache, Channel ch, VersionedEncoder encoder, byte[] listenerId,
                                           byte version, ClientEventType targetEventType, BloomFilter<byte[]> bloomFilter) {
         super(cache, ch, encoder, listenerId, version, targetEventType);
         this.bloomFilter = bloomFilter;
      }

      boolean isSendEvent(CacheEntryEvent<byte[], byte[]> event) {
         if (super.isSendEvent(event)) {
            if (bloomFilter.possiblyPresent(event.getKey())) {
               if (log.isTraceEnabled()) {
                  log.tracef("Event %s passed bloom filter", event);
               }
               return true;
            } else if (log.isTraceEnabled()) {
               log.tracef("Event %s didn't pass bloom filter", event);
            }
         }
         return false;
      }
   }

   @Listener(clustered = false, primaryOnly = true)
   private class PrimaryStatelessClientEventSender extends BaseClientEventSender {
      private final Cache<Address, ServerAddress> addressCache;
      private volatile int pendingTopologyId = -1;
      private volatile ConsistentHash pendingConsistentHash;
      private final AtomicInteger topologyRetryCount = new AtomicInteger();
      // The following are guarded by this. They track the primary ownership changes between the topologies queued
      // for this connection, so superseded topologies never lose a change that the client has to fence.
      private ConsistentHash lastQueuedConsistentHash;
      private BitSet pendingChangedSegments = new BitSet();
      private int lastSentSequence = -1;

      PrimaryStatelessClientEventSender(Cache cache, Channel ch, VersionedEncoder encoder, byte[] listenerId,
                                        byte version, ClientEventType targetEventType,
                                        Cache<Address, ServerAddress> addressCache) {
         super(cache, ch, encoder, listenerId, version, targetEventType);
         this.addressCache = Objects.requireNonNull(addressCache);
      }

      @TopologyChanged
      public void onTopologyChange(TopologyChangedEvent<?, ?> event) {
         if (event.isPre() || isChannelDisconnected()) {
            return;
         }
         ConsistentHash consistentHash = event.getReadConsistentHashAtEnd();
         if (consistentHash != null) {
            queueTopology(event.getNewTopologyId(), consistentHash);
         }
      }

      void sendCurrentTopology() {
         var distributionManager = cache.getAdvancedCache().getDistributionManager();
         if (distributionManager != null) {
            var topology = distributionManager.getCacheTopology();
            queueTopology(topology.getTopologyId(), topology.getReadConsistentHash());
         }
      }

      private synchronized void queueTopology(int topologyId, ConsistentHash consistentHash) {
         // Registration's snapshot can race a topology notification. Never replace a newer pending update.
         if (topologyId <= pendingTopologyId || consistentHash == null) {
            return;
         }
         // Record the changes before the previous snapshot is superseded, so A -> B -> A is not lost
         if (lastQueuedConsistentHash != null) {
            addPrimaryChanges(pendingChangedSegments, lastQueuedConsistentHash, consistentHash);
         }
         lastQueuedConsistentHash = consistentHash;
         pendingTopologyId = topologyId;
         pendingConsistentHash = consistentHash;
         topologyRetryCount.set(0);
         blockingExecutor.execute(() -> trySendTopology(topologyId, consistentHash));
      }

      private static void addPrimaryChanges(BitSet changed, ConsistentHash previous, ConsistentHash current) {
         int numSegments = current.getNumSegments();
         if (previous.getNumSegments() != numSegments) {
            changed.set(0, numSegments);
            return;
         }
         for (int segment = 0; segment < numSegments; ++segment) {
            if (!Objects.equals(previous.locatePrimaryOwnerForSegment(segment), current.locatePrimaryOwnerForSegment(segment))) {
               changed.set(segment);
            }
         }
      }

      private void trySendTopology(int topologyId, ConsistentHash consistentHash) {
         if (isChannelDisconnected() || pendingTopologyId != topologyId || pendingConsistentHash != consistentHash) {
            return;
         }
         Map<Address, ServerAddress> serverEndpoints;
         try {
            serverEndpoints = new HashMap<>(addressCache);
         } catch (IllegalLifecycleStateException e) {
            // The server is stopping. Close the connection, so the client retires it rather than wait for a snapshot.
            if (log.isTraceEnabled()) {
               log.tracef(e, "Closing %s as the address cache is stopping", this.ch);
            }
            this.ch.close();
            return;
         }
         if (!serverEndpoints.keySet().containsAll(consistentHash.getMembers())) {
            // Never send a partial topology, as missing owners would be written as the wrong owner.
            // Keep retrying until the address cache is complete, this is cancelled when a newer topology
            // arrives or the channel is disconnected. Back off after the initial attempts.
            int attempt = topologyRetryCount.incrementAndGet();
            long delayMillis = attempt <= 20 ? 50 : 1000;
            if (log.isTraceEnabled()) {
               log.tracef("Delaying topology update (attempt %d) as addressCache does not contain all members: %s vs %s",
                     attempt, serverEndpoints.keySet(), consistentHash.getMembers());
            }
            // The timer fires on the event loop, but reading addressCache is blocking, so hand off to the blocking executor
            this.ch.eventLoop().schedule(() -> blockingExecutor.execute(() -> trySendTopology(topologyId, consistentHash)),
                  delayMillis, TimeUnit.MILLISECONDS);
            return;
         }
         int clientTopologyId = consistentHash.hashCode();
         HashDistAware20Response topologyResponse = new HashDistAware20Response(clientTopologyId, serverEndpoints, consistentHash.getNumSegments(), Constants.DEFAULT_CONSISTENT_HASH_VERSION);
         InetAddress localAddress = ((InetSocketAddress) this.ch.localAddress()).getAddress();
         synchronized (this) {
            // The address-cache read above can block while a newer topology is queued.
            if (isChannelDisconnected() || pendingTopologyId != topologyId || pendingConsistentHash != consistentHash) {
               return;
            }
            BitSet changedSegments = pendingChangedSegments;
            pendingChangedSegments = new BitSet();
            Events.TopologyChangedEvent tce = new Events.TopologyChangedEvent(version, 0, listenerId, topologyId,
                  topologyResponse, consistentHash, localAddress, lastSentSequence, changedSegments);
            lastSentSequence = topologyId;
            pendingConsistentHash = null;
            sendTopologyEvent(tce);
         }
      }
   }

   @Listener(clustered = false, primaryOnly = true)
   private class BloomAwarePrimaryStatelessClientEventSender extends PrimaryStatelessClientEventSender {
      private final BloomFilter<byte[]> bloomFilter;

      BloomAwarePrimaryStatelessClientEventSender(Cache cache, Channel ch, VersionedEncoder encoder, byte[] listenerId,
                                                  byte version, ClientEventType targetEventType, BloomFilter<byte[]> bloomFilter,
                                                  Cache<Address, ServerAddress> addressCache) {
         super(cache, ch, encoder, listenerId, version, targetEventType, addressCache);
         this.bloomFilter = bloomFilter;
      }

      @Override
      boolean isSendEvent(CacheEntryEvent<byte[], byte[]> event) {
         if (super.isSendEvent(event)) {
            if (bloomFilter.possiblyPresent(event.getKey())) {
               if (log.isTraceEnabled()) {
                  log.tracef("Event %s passed bloom filter", event);
               }
               return true;
            } else if (log.isTraceEnabled()) {
               log.tracef("Event %s didn't pass bloom filter", event);
            }
         }
         return false;
      }
   }

   private abstract class BaseClientEventSender {
      protected final Channel ch;
      protected final VersionedEncoder encoder;
      protected final byte[] listenerId;
      protected final byte version;
      protected final ClientEventType targetEventType;
      protected final Cache cache;

      final AtomicInteger eventSize = new AtomicInteger();
      final Queue<Events.Event> eventQueue = new ConcurrentLinkedQueue<>();
      // At most one topology event waits to be written. A newer one replaces it and keeps its changed segments.
      final AtomicReference<Events.TopologyChangedEvent> pendingTopology = new AtomicReference<>();

      private final Runnable writeEventsIfPossible = this::writeEventsIfPossible;
      private volatile LockManager lockManager;

      BaseClientEventSender(Cache cache, Channel ch, VersionedEncoder encoder, byte[] listenerId, byte version, ClientEventType targetEventType) {
         this.cache = cache;
         this.ch = ch;
         this.encoder = encoder;
         this.listenerId = listenerId;
         this.version = version;
         this.targetEventType = targetEventType;
      }

      void init() {
         lockManager = ((AdvancedCache<?, ?>) cache).getLockManager();
         ch.closeFuture().addListener(f -> {
            if (log.isDebugEnabled()) {
               log.debugf("Channel disconnected, removing event sender listener for id: %s", Util.printArray(listenerId));
            }
            unblockCommands();
            removeClientListener(listenerId, cache);
         });
      }

      void unblockCommands() {
         Events.Event event;
         while ((event = eventQueue.poll()) != null) {
            CompletableFuture<Void> future = event.backpressureFuture;
            if (future != null) {
               future.complete(null);
            }
         }
         eventSize.set(0);
      }

      boolean hasChannel(Channel channel) {
         return ch == channel;
      }

      void writeEventsIfPossible() {
         boolean written = false;
         while (ch.isWritable()) {
            Events.Event event = pendingTopology.getAndSet(null);
            if (event == null) {
               event = eventQueue.poll();
               if (event == null) {
                  break;
               }
               eventSize.decrementAndGet();
            }
            if (log.isTraceEnabled()) log.tracef("Write event: %s to channel %s", event, ch);
            ByteBuf buf = ch.alloc().ioBuffer();
            encoder.writeEvent(event, buf);
            ch.write(buf);
            CompletableFuture<Void> future = event.backpressureFuture;
            if (future != null) {
               future.complete(null);
            }
            written = true;
         }
         if (written) {
            ch.flush();
         }
      }

      @CacheEntryCreated
      @CacheEntryModified
      @CacheEntryRemoved
      @CacheEntryExpired
      public CompletionStage<Void> onCacheEvent(CacheEntryEvent<byte[], byte[]> event) {
         if (isSendEvent(event)) {
            long version;
            Metadata metadata;
            if ((metadata = event.getMetadata()) != null && metadata.version() != null) {
               version = ((NumericVersion) metadata.version()).getVersion();
            } else {
               version = 0;
            }
            Object k = event.getKey();
            Object v = event.getValue();
            sendEvent((byte[]) k, (byte[]) v, version, event);
         }
         return null;
      }

      boolean isSendEvent(CacheEntryEvent<byte[], byte[]> event) {
         if (isChannelDisconnected()) {
            log.debug("Channel disconnected, ignoring event");
            return false;
         } else {
            switch (event.getType()) {
               case CACHE_ENTRY_CREATED:
               case CACHE_ENTRY_MODIFIED:
               case CACHE_ENTRY_REMOVED:
                  return !event.isPre();
               case CACHE_ENTRY_EXPIRED:
                  return true;
               default:
                  throw log.unexpectedEvent(event);
            }
         }
      }

      boolean isChannelDisconnected() {
         return !ch.isOpen();
      }

      void sendEvent(byte[] key, byte[] value, long dataVersion, CacheEntryEvent event) {
         int size = eventSize.incrementAndGet();
         if (size >= maxSize) {
            eventSize.decrementAndGet();
            log.clientEventQueueOverflow(Util.printArray(listenerId), ch);
            unblockCommands();
            ch.close();
            return;
         }

         CompletableFuture<Void> future = null;
         if (size >= highWaterMark) {
            future = new CompletableFuture<>();
            if (log.isTraceEnabled()) {
               log.tracef("Event queue at high water mark (%d), registering backpressure for key %s on listener %s",
                     highWaterMark, Util.toStr(key), Util.printArray(listenerId));
            }
            try {
               Object lockKey = event.getKey();
               if (lockKey instanceof byte[] bytes) {
                  lockKey = new WrappedByteArray(bytes);
               }
               CompletableFuture<Void> eventFuture = future;
               lockManager.addPostUnlockListener(lockKey, () -> eventFuture);
            } catch (IllegalStateException e) {
               if (log.isTraceEnabled()) {
                  log.tracef("Could not register backpressure listener for key %s: %s", Util.toStr(key), e.getMessage());
               }
            }
         }

         Events.Event remoteEvent = createRemoteEvent(key, value, dataVersion, event, future);
         if (log.isTraceEnabled())
            log.tracef("Queue event %s, before queuing event queue size is %d", remoteEvent, size - 1);
         eventQueue.add(remoteEvent);

         if (ch.isWritable()) {
            ch.eventLoop().submit(writeEventsIfPossible);
         }
      }

      void sendTopologyEvent(Events.TopologyChangedEvent tce) {
         // Topology events intentionally bypass the maxSize overflow check and the event queue. Closing the channel
         // because a topology event didn't fit would force the client to fail over for a rare, mandatory event.
         // An event that was not written yet is replaced by the newest snapshot, which also carries the segments
         // changed by the replaced one, so the pending state remains bounded when the channel is not writable.
         pendingTopology.accumulateAndGet(tce, (older, newer) -> older == null ? newer : newer.coalesce(older));
         if (log.isTraceEnabled())
            log.tracef("Queue topology event %s", tce);

         if (ch.isWritable()) {
            ch.eventLoop().submit(writeEventsIfPossible);
         }
      }

      private Events.Event createRemoteEvent(byte[] key, byte[] value, long dataVersion, CacheEntryEvent event,
                                              CompletableFuture<Void> backpressureFuture) {
         switch (targetEventType) {
            case PLAIN:
               switch (event.getType()) {
                  case CACHE_ENTRY_CREATED:
                  case CACHE_ENTRY_MODIFIED:
                     KeyValuePair<HotRodOperation, Boolean> responseType = getEventResponseType(event);
                     return new Events.KeyWithVersionEvent(version, getEventId(event), responseType.getKey(), listenerId,
                           responseType.getValue(), key, dataVersion, backpressureFuture);
                  case CACHE_ENTRY_REMOVED:
                  case CACHE_ENTRY_EXPIRED:
                     responseType = getEventResponseType(event);
                     return new Events.KeyEvent(version, getEventId(event), responseType.getKey(), listenerId,
                           responseType.getValue(), key, backpressureFuture);
                  default:
                     throw log.unexpectedEvent(event);
               }
            case CUSTOM_PLAIN:
               KeyValuePair<HotRodOperation, Boolean> responseType = getEventResponseType(event);
               return new Events.CustomEvent(version, getEventId(event), responseType.getKey(), listenerId,
                     responseType.getValue(), value, backpressureFuture);
            case CUSTOM_RAW:
               responseType = getEventResponseType(event);
               return new Events.CustomRawEvent(version, getEventId(event), responseType.getKey(), listenerId,
                     responseType.getValue(), value, backpressureFuture);
            default:
               throw new IllegalArgumentException("Event type not supported: " + targetEventType);
         }
      }

      protected long getEventId(CacheEntryEvent event) {
         return 0;
      }

      private KeyValuePair<HotRodOperation, Boolean> getEventResponseType(CacheEntryEvent event) {
         switch (event.getType()) {
            case CACHE_ENTRY_CREATED:
               return new KeyValuePair<>(HotRodOperation.CACHE_ENTRY_CREATED_EVENT,
                     ((CacheEntryCreatedEvent) event).isCommandRetried());
            case CACHE_ENTRY_MODIFIED:
               return new KeyValuePair<>(HotRodOperation.CACHE_ENTRY_MODIFIED_EVENT,
                     ((CacheEntryModifiedEvent) event).isCommandRetried());
            case CACHE_ENTRY_REMOVED:
               return new KeyValuePair<>(HotRodOperation.CACHE_ENTRY_REMOVED_EVENT,
                     ((CacheEntryRemovedEvent) event).isCommandRetried());
            case CACHE_ENTRY_EXPIRED:
               return new KeyValuePair<>(HotRodOperation.CACHE_ENTRY_EXPIRED_EVENT, false);
            default:
               throw log.unexpectedEvent(event);
         }
      }
   }

   private BaseClientEventSender getClientEventSender(boolean includeState, Channel ch, VersionedEncoder encoder,
                                                      byte version, Cache cache, byte[] listenerId,
                                                      ClientEventType eventType, long messageId,
                                                      BloomFilter<byte[]> bloomFilter) {
      BaseClientEventSender bces;
      if (includeState) {
         bces = new StatefulClientEventSender(cache, ch, encoder, listenerId, version, eventType, messageId);
      } else {
         if (bloomFilter != null) {
            bces = new BloomAwareStatelessClientEventSender(cache, ch, encoder, listenerId, version, eventType,
                                                            bloomFilter);
         } else {
            bces = new StatelessClientEventSender(cache, ch, encoder, listenerId, version, eventType);
         }
      }

      bces.init();

      return bces;
   }

}

enum ClientEventType {
   PLAIN,
   CUSTOM_PLAIN,
   CUSTOM_RAW;

   static ClientEventType createType(boolean isCustom, boolean useRawData, byte version) {
      if (isCustom) {
         if (useRawData && HotRodVersion.HOTROD_21.isAtLeast(version)) {
            return CUSTOM_RAW;
         }
         return CUSTOM_PLAIN;
      }
      return PLAIN;
   }
}
