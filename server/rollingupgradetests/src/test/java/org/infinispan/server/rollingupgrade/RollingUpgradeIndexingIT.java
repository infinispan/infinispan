package org.infinispan.server.rollingupgrade;

import static org.assertj.core.api.Assertions.assertThat;
import static org.infinispan.server.test.core.Common.sync;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.infinispan.client.hotrod.RemoteCache;
import org.infinispan.client.hotrod.RemoteCacheManager;
import org.infinispan.client.hotrod.RemoteSchemasAdmin;
import org.infinispan.client.hotrod.configuration.ClientIntelligence;
import org.infinispan.client.hotrod.configuration.ConfigurationBuilder;
import org.infinispan.client.rest.RestClient;
import org.infinispan.client.rest.RestResponse;
import org.infinispan.client.rest.configuration.RestClientConfigurationBuilder;
import org.infinispan.commons.api.query.Query;
import org.infinispan.commons.configuration.BasicConfiguration;
import org.infinispan.commons.configuration.StringConfiguration;
import org.infinispan.commons.marshall.ProtoStreamMarshaller;
import org.infinispan.protostream.FileDescriptorSource;
import org.infinispan.protostream.sampledomain.NumericAggregation;
import org.infinispan.protostream.sampledomain.TestDomainSCI;
import org.infinispan.protostream.sampledomain.bank.User;
import org.infinispan.protostream.types.java.CommonTypesSchema;
import org.infinispan.server.test.api.TestUser;
import org.infinispan.server.test.core.compatibility.Compatibility;
import org.infinispan.server.test.core.rollingupgrade.RollingUpgradeConfiguration;
import org.infinispan.server.test.core.rollingupgrade.RollingUpgradeConfigurationBuilder;
import org.infinispan.server.test.core.rollingupgrade.RollingUpgradeHandler;
import org.infinispan.testing.Eventually;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

public class RollingUpgradeIndexingIT {

   @Test
   public void testRollingUpgradeWithAverage() throws Throwable {
      String cacheName = "rolling-upgrade-average";
      String xml = """
            <distributed-cache name="%s" owners="1">
               <indexing storage="local-heap">
                  <indexed-entities>
                     <indexed-entity>aggregation.NumericAggregation</indexed-entity>
                  </indexed-entities>
               </indexing>
            </distributed-cache>
            """.formatted(cacheName);

      RollingUpgradeConfigurationBuilder builder = new RollingUpgradeConfigurationBuilder(
            getClass().getName(), RollingUpgradeTestUtil.getFromVersion(), RollingUpgradeTestUtil.getToVersion())
            .configurationUpdater(b -> {
               ProtoStreamMarshaller protoStreamMarshaller = new ProtoStreamMarshaller();
               protoStreamMarshaller.register(new CommonTypesSchema());
               FileDescriptorSource descriptor = FileDescriptorSource.fromString(
                     NumericAggregation.NumericAggregationSchema.INSTANCE.getName(),
                     NumericAggregation.NumericAggregationSchema.INSTANCE.getContent());
               protoStreamMarshaller.getSerializationContext().registerProtoFiles(descriptor);
               b.marshaller(protoStreamMarshaller);
               b.addContextInitializer(NumericAggregation.NumericAggregationSchema.INSTANCE);
               return b;
            })
            .jgroupsProtocol("tcp")
            .nodeCount(2)
            .handlers(
                  uh -> initializeAverageCache(uh, cacheName, new StringConfiguration(xml)),
                  uh -> assertAverageQuery(uh, cacheName)
            );

      RollingUpgradeConfiguration configuration = builder.build();
      Assumptions.assumeFalse(Compatibility.INSTANCE.isCompatibilitySkip(configuration));
      RollingUpgradeHandler.performUpgrade(configuration);
   }

   @Test
   public void testRollingUpgradeWithIndexes() throws Throwable {
      String cacheName = "rolling-upgrade";
      int nodeCount = 2;
      String xml = """
            <distributed-cache name="%s" statistics="true">
               <persistence passivation="false">
                  <file-store shared="false" />
               </persistence>
               <indexing startup-mode="REINDEX">
                  <indexed-entities>
                     <indexed-entity>%s</indexed-entity>
                  </indexed-entities>
               </indexing>
            </distributed-cache>
            """.formatted(cacheName, User.ENTITY_NAME);

      RollingUpgradeConfigurationBuilder builder = new RollingUpgradeConfigurationBuilder(
            this.getClass().getName(),
            RollingUpgradeTestUtil.getFromVersion(),
            RollingUpgradeTestUtil.getToVersion()
      )
            .configurationUpdater(b -> {
               ProtoStreamMarshaller protoStreamMarshaller = new ProtoStreamMarshaller();
               protoStreamMarshaller.register(new CommonTypesSchema());
               FileDescriptorSource descriptor = FileDescriptorSource.fromString(TestDomainSCI.INSTANCE.getName(), TestDomainSCI.INSTANCE.getContent());
               protoStreamMarshaller.getSerializationContext().registerProtoFiles(descriptor);
               b.marshaller(protoStreamMarshaller);
               b.addContextInitializer(TestDomainSCI.INSTANCE);
               return b;
            })
            .jgroupsProtocol("tcp")
            .nodeCount(nodeCount)
            .handlers(
                  uh -> handleInitializer(uh, cacheName, new StringConfiguration(xml)),
                  uh -> assertDataIsCorrect("validate", uh, cacheName)
            );

      RollingUpgradeConfiguration configuration = builder.build();
      Assumptions.assumeFalse(Compatibility.INSTANCE.isCompatibilitySkip(configuration));
      RollingUpgradeHandler.performUpgrade(configuration);
   }

   private void handleInitializer(RollingUpgradeHandler uh, String cacheName, BasicConfiguration configuration) {
      RemoteSchemasAdmin schemas = uh.getRemoteCacheManager().administration().schemas();
      schemas.createOrUpdate(TestDomainSCI.INSTANCE);
      assertThat(schemas.retrieveError(TestDomainSCI.INSTANCE.getName())).isEmpty();
      RemoteCache<String, User> cache = uh.getRemoteCacheManager()
            .administration()
            .getOrCreateCache(cacheName, configuration);
      cache.put("1", getUser());
      assertDataIsCorrect("init", uh, cacheName);
   }

   private void initializeAverageCache(RollingUpgradeHandler uh, String cacheName, BasicConfiguration configuration) {
      RemoteSchemasAdmin schemas = uh.getRemoteCacheManager().administration().schemas();
      schemas.createOrUpdate(NumericAggregation.NumericAggregationSchema.INSTANCE);
      assertThat(schemas.retrieveError(NumericAggregation.NumericAggregationSchema.INSTANCE.getName())).isEmpty();
      RemoteCache<String, NumericAggregation> cache = uh.getRemoteCacheManager()
            .administration()
            .getOrCreateCache(cacheName, configuration);
      cache.put("one", new NumericAggregation("values", 1, 1L));
      cache.put("two", new NumericAggregation("values", 2, 2L));
   }

   private boolean assertAverageQuery(RollingUpgradeHandler uh, String cacheName) {
      if (uh.getCurrentState() == RollingUpgradeHandler.STATE.ADDED_NEW && allOldNodesStopped(uh)) {
         try (RemoteCacheManager remoteCacheManager = createNewNodeRemoteCacheManager(uh)) {
            RemoteCache<String, NumericAggregation> cache = remoteCacheManager.getCache(cacheName);
            assertThat(average(cache, "select avg(integerValue) from aggregation.NumericAggregation"))
                  .containsExactly(new Object[] {1.5d});
            assertThat(average(cache, "select category, avg(longValue) from aggregation.NumericAggregation group by category"))
                  .containsExactly(new Object[] {"values", 1.5d});
            assertThat(average(cache, "select category, count(longValue), avg(longValue) from aggregation.NumericAggregation group by category"))
                  .containsExactly(new Object[] {"values", 2L, 1.5d});
         }
      }
      return true;
   }

   private static boolean allOldNodesStopped(RollingUpgradeHandler uh) {
      for (int node = 0; node < uh.getConfiguration().nodeCount(); node++) {
         if (uh.getFromDriver().isRunning(node)) {
            return false;
         }
      }
      return true;
   }

   private RemoteCacheManager createNewNodeRemoteCacheManager(RollingUpgradeHandler uh) {
      ConfigurationBuilder builder = new ConfigurationBuilder();
      builder.clientIntelligence(ClientIntelligence.BASIC)
            .addContextInitializer(NumericAggregation.NumericAggregationSchema.INSTANCE)
            .security().authentication().enable().username(TestUser.ADMIN.getUser()).password(TestUser.ADMIN.getPassword());
      builder.addServer().host(uh.getToDriver().getServerAddress(0).getHostAddress()).port(11222);
      return uh.getToDriver().createRemoteCacheManager(builder);
   }

   private static List<Object[]> average(RemoteCache<String, NumericAggregation> cache, String queryString) {
      Query<Object[]> query = cache.query(queryString);
      return query.list();
   }

   private static @NonNull User getUser() {
      User user = new User();
      user.setId(1);
      user.setName("Tom");
      user.setSurname("Cat");
      user.setAccountIds(Collections.emptySet());
      user.setAddresses(Collections.emptyList());
      user.setGender(User.Gender.MALE);
      return user;
   }

   private boolean assertDataIsCorrect(String phase, RollingUpgradeHandler ruh, String cacheName) {
      RestClientConfigurationBuilder restBuilder = new RestClientConfigurationBuilder();
      restBuilder.security().authentication().enable().username(TestUser.ADMIN.getUser()).password(TestUser.ADMIN.getPassword());
      RestClient rest = ruh.rest(0, restBuilder);
      Eventually.eventually(
            "Reindexing incomplete: " + phase,
            () -> {
               RestResponse stats = sync(rest.cache(cacheName).searchStats());
               System.out.println(stats.body());
               return stats.body().contains("types\":{\"sample_domain.User\":{\"count\":1");
            },
            ruh.getFromDriver().getTimeout(), 1, TimeUnit.SECONDS);
      RemoteCache<String, User> cache = ruh.getRemoteCacheManager().getCache(cacheName);
      assertThat(cache.size()).isEqualTo(1);
      assertThat(cache.get("1")).isEqualTo(getUser());
      return true;
   }
}
