package org.infinispan.configuration.serializer;

import static org.assertj.core.api.Assertions.assertThat;

import org.infinispan.commons.dataconversion.MediaType;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.Configuration;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.global.GlobalConfiguration;
import org.infinispan.configuration.parsing.ConfigurationBuilderHolder;
import org.infinispan.configuration.parsing.ParserRegistry;
import org.infinispan.configuration.parsing.Schema;
import org.infinispan.distribution.ch.impl.HashFunctionPartitioner;
import org.infinispan.distribution.ch.impl.RESPHashFunctionPartitioner;
import org.infinispan.remoting.transport.jgroups.EmbeddedJGroupsChannelConfigurator;
import org.testng.annotations.Test;

@Test(testName = "configuration.serializer.ConfigurationSerializerTest", groups = "functional")
public class ConfigurationSerializerTest extends AbstractTestNGConfigurationSerializerTest {

   public void testSimpleCacheConversion() {
      String name = "some-name";
      ConfigurationBuilder cb = new ConfigurationBuilder();
      cb.clustering().cacheMode(CacheMode.LOCAL);
      cb.clustering().hash()
            .numOwners(1)
            .keyPartitioner(new RESPHashFunctionPartitioner());
      cb.invocationBatching().enable(true);
      assertConfigurationMatch(name, cb.build());
   }

   public void testReplicatedCacheConversion() {
      String name = "some-name";
      ConfigurationBuilder cb = new ConfigurationBuilder();
      cb.clustering().cacheMode(CacheMode.REPL_SYNC);
      cb.clustering().hash().numOwners(1).keyPartitioner(new RESPHashFunctionPartitioner());
      cb.invocationBatching().enable(true);

      assertConfigurationMatch(name, cb.build());
   }

   public void testReplicatedCacheClusteringMatch() {
      ConfigurationBuilder cb1 = new ConfigurationBuilder();
      cb1.clustering().cacheMode(CacheMode.REPL_SYNC);
      cb1.clustering().hash().numOwners(1).keyPartitioner(new RESPHashFunctionPartitioner());
      Configuration numOwners1 = cb1.build();

      ConfigurationBuilder cb2 = new ConfigurationBuilder();
      cb2.clustering().cacheMode(CacheMode.REPL_SYNC);
      cb2.clustering().hash().numOwners(100).keyPartitioner(new RESPHashFunctionPartitioner());
      Configuration numOwners100 = cb2.build();

      // Assert only num-owners still match.
      assertThat(numOwners1.matches(numOwners100)).isTrue();

      // Assert that other parameters are taken into account.
      cb2.clustering().hash().keyPartitioner(new HashFunctionPartitioner());
      assertThat(numOwners1.matches(cb2.build())).isFalse();
   }

   public void testDistributedCacheConversion() {
      String name = "some-name";
      ConfigurationBuilder cb = new ConfigurationBuilder();
      cb.clustering().cacheMode(CacheMode.DIST_SYNC);
      cb.clustering().hash().numOwners(1).keyPartitioner(new RESPHashFunctionPartitioner());
      cb.invocationBatching().enable(true);

      assertConfigurationMatch(name, cb.build());
   }

   public void testVersionedConversionOmitsAliasesNewerThanTarget() {
      String name = "some-name";
      ConfigurationBuilder cb = new ConfigurationBuilder();
      cb.clustering().cacheMode(CacheMode.LOCAL);
      cb.aliases("alias1");
      Configuration before = cb.build();

      // Schema URI content is irrelevant to the gate itself, only major/minor drive isSince().
      String converted = before.toStringConfiguration(name, MediaType.APPLICATION_XML, true, new Schema("urn:infinispan:test:14.0", 14, 0));
      assertThat(converted).doesNotContain("alias1");

      ParserRegistry registry = new ParserRegistry(Thread.currentThread().getContextClassLoader());
      ConfigurationBuilderHolder holder = registry.parse(converted, MediaType.APPLICATION_XML);
      Configuration after = holder.getNamedConfigurationBuilders().get(name).build();
      assertThat(after.aliases()).isEmpty();
   }

   public void testVersionedConversionWritesStatisticsAsAttributeBefore164() {
      String name = "some-name";
      ConfigurationBuilder cb = new ConfigurationBuilder();
      cb.clustering().cacheMode(CacheMode.LOCAL);
      cb.statistics().enable().hotKeys().enabled(true).topK(250);
      Configuration before = cb.build();

      // A 16.3 node knows statistics only as a cache attribute.
      // The <statistics> element and <hot-keys> arrived in 16.4.
      String converted = before.toStringConfiguration(name, MediaType.APPLICATION_XML, true, new Schema("urn:infinispan:test:16.3", 16, 3));
      assertThat(converted).doesNotContain("<statistics").doesNotContain("hot-keys");

      ParserRegistry registry = new ParserRegistry(Thread.currentThread().getContextClassLoader());
      ConfigurationBuilderHolder holder = registry.parse(converted, MediaType.APPLICATION_XML);
      Configuration after = holder.getNamedConfigurationBuilders().get(name).build();
      assertThat(after.statistics().enabled()).isTrue();
      assertThat(after.statistics().hotKeys().enabled()).isFalse();
   }

   public void testStatisticsWithoutHotKeysWrittenAsAttribute() {
      String name = "some-name";
      ConfigurationBuilder cb = new ConfigurationBuilder();
      cb.clustering().cacheMode(CacheMode.LOCAL);
      cb.statistics().enable();
      Configuration before = cb.build();

      // Clients serialise without a target version and may send the result to an older server.
      // Without hot-keys there is nothing that needs the 16.4 element, so the attribute form is kept.
      String converted = before.toStringConfiguration(name);
      assertThat(converted).doesNotContain("<statistics").contains("statistics=\"true\"");

      ParserRegistry registry = new ParserRegistry(Thread.currentThread().getContextClassLoader());
      ConfigurationBuilderHolder holder = registry.parse(converted, MediaType.APPLICATION_XML);
      Configuration after = holder.getNamedConfigurationBuilders().get(name).build();
      assertThat(after.statistics().enabled()).isTrue();
      assertThat(after.statistics().hotKeys().enabled()).isFalse();
   }

   public void testHotKeysWithUnsafeAttributesRoundTrip() {
      String name = "some-name";
      ConfigurationBuilder cb = new ConfigurationBuilder();
      cb.clustering().cacheMode(CacheMode.LOCAL);
      cb.statistics().enable().hotKeys().enabled(true).topK(250);
      // Written as an attribute of the cache element, it must not end up after the <statistics> child element.
      cb.unsafe().unreliableReturnValues(true);
      Configuration before = cb.build();

      String converted = before.toStringConfiguration(name);

      ParserRegistry registry = new ParserRegistry(Thread.currentThread().getContextClassLoader());
      ConfigurationBuilderHolder holder = registry.parse(converted, MediaType.APPLICATION_XML);
      Configuration after = holder.getNamedConfigurationBuilders().get(name).build();
      assertThat(after.unsafe().unreliableReturnValues()).isTrue();
      assertThat(after.statistics().enabled()).isTrue();
      assertThat(after.statistics().hotKeys().enabled()).isTrue();
      assertThat(after.statistics().hotKeys().topK()).isEqualTo(250);
   }

   public void testStatisticsElementFollowsSchemaOrder() {
      String name = "some-name";
      ConfigurationBuilder cb = new ConfigurationBuilder();
      cb.clustering().cacheMode(CacheMode.LOCAL);
      cb.statistics().enable().hotKeys().enabled(true).topK(250);
      // The schema places expiration before statistics in the cache element sequence.
      cb.expiration().lifespan(1000);
      Configuration before = cb.build();

      String converted = before.toStringConfiguration(name);
      int expiration = converted.indexOf("<expiration");
      int statistics = converted.indexOf("<statistics");
      assertThat(expiration).as("expiration element in %s", converted).isNotNegative();
      assertThat(statistics).as("statistics element in %s", converted).isGreaterThan(expiration);

      ParserRegistry registry = new ParserRegistry(Thread.currentThread().getContextClassLoader());
      ConfigurationBuilderHolder holder = registry.parse(converted, MediaType.APPLICATION_XML);
      Configuration after = holder.getNamedConfigurationBuilders().get(name).build();
      assertThat(after.expiration().lifespan()).as("lifespan after round-trip").isEqualTo(1000);
      assertThat(after.statistics().enabled()).as("statistics after round-trip").isTrue();
      assertThat(after.statistics().hotKeys().enabled()).as("hot keys after round-trip").isTrue();
      assertThat(after.statistics().hotKeys().topK()).as("top-k after round-trip").isEqualTo(250);
   }

   public void testDisabledHotKeysWithTopKRoundTrip() {
      String name = "some-name";
      ConfigurationBuilder cb = new ConfigurationBuilder();
      cb.clustering().cacheMode(CacheMode.LOCAL);
      // Tracking is off, but the configured top-k must survive so enabling tracking later keeps it.
      cb.statistics().enable().hotKeys().enabled(false).topK(250);
      Configuration before = cb.build();

      String converted = before.toStringConfiguration(name);

      ParserRegistry registry = new ParserRegistry(Thread.currentThread().getContextClassLoader());
      ConfigurationBuilderHolder holder = registry.parse(converted, MediaType.APPLICATION_XML);
      Configuration after = holder.getNamedConfigurationBuilders().get(name).build();
      assertThat(after.statistics().enabled()).as("statistics after round-trip of %s", converted).isTrue();
      assertThat(after.statistics().hotKeys().enabled()).as("hot keys after round-trip of %s", converted).isFalse();
      assertThat(after.statistics().hotKeys().topK()).as("top-k after round-trip of %s", converted).isEqualTo(250);
   }

   @Override
   protected void compareExtraGlobalConfiguration(GlobalConfiguration before, GlobalConfiguration after) {
      for (var stackBefore : before.transport().jgroups().stacks()) {
         EmbeddedJGroupsChannelConfigurator.RemoteSites sitesBefore = stackBefore.configurator().getUncombinedRemoteSites();
         if (sitesBefore != null) {
            var stackAfter = after.transport().jgroups().stacks().stream()
                  .filter(s -> s.name().equals(stackBefore.name())).findFirst().orElse(null);
            assertThat(stackAfter).as("Stack %s missing after roundtrip", stackBefore.name()).isNotNull();
            EmbeddedJGroupsChannelConfigurator.RemoteSites sitesAfter = stackAfter.configurator().getUncombinedRemoteSites();
            assertThat(sitesAfter).as("Remote sites for stack %s missing after roundtrip", stackBefore.name()).isNotNull();
            assertThat(sitesAfter.getDefaultStack()).isEqualTo(sitesBefore.getDefaultStack());
            assertThat(sitesAfter.getRemoteSites().keySet()).isEqualTo(sitesBefore.getRemoteSites().keySet());
            for (var entry : sitesBefore.getRemoteSites().entrySet()) {
               assertThat(sitesAfter.getRemoteSites().get(entry.getKey()).getStack())
                     .isEqualTo(entry.getValue().getStack());
            }
         }
      }
   }

   private static void assertConfigurationMatch(String name, Configuration before) {
      String converted = before.toStringConfiguration(name);

      ParserRegistry registry = new ParserRegistry(Thread.currentThread().getContextClassLoader());
      ConfigurationBuilderHolder holder = registry.parse(converted, MediaType.APPLICATION_XML);
      ConfigurationBuilder afterBuilder = holder.getNamedConfigurationBuilders().get(name);

      assertThat(afterBuilder).isNotNull();
      Configuration after = afterBuilder.build();
      assertThat(after.matches(before)).isTrue();

      before.validateUpdate(name, after);
      before.update(name, after);
   }
}
