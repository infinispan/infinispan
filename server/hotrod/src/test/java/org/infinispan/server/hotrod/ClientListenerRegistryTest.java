package org.infinispan.server.hotrod;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Set;

import org.infinispan.notifications.cachelistener.annotation.CacheEntryCreated;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryExpired;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryModified;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryRemoved;
import org.infinispan.test.AbstractInfinispanTest;
import org.testng.annotations.Test;

@Test(groups = "unit", testName = "server.hotrod.ClientListenerRegistryTest")
public class ClientListenerRegistryTest extends AbstractInfinispanTest {

   private static final Set<Class<?>> ALL_ENTRY_EVENTS = Set.of(CacheEntryCreated.class, CacheEntryModified.class,
                                                                 CacheEntryRemoved.class, CacheEntryExpired.class);

   @Test
   public void testZeroInterestsKeepsLegacyAllEntryEvents() {
      // 0 must keep its legacy meaning so clients behave the same against old and
      // new servers during a rolling upgrade
      assertEquals(ALL_ENTRY_EVENTS, ClientListenerRegistry.listenerFilterAnnotations(0));
      assertFalse(ClientListenerRegistry.isFailoverOnly(0));
   }

   @Test
   public void testFailoverOnlyInterestMeansNoEntryEvents() {
      assertEquals(Set.of(), ClientListenerRegistry.listenerFilterAnnotations(0x10));
      assertTrue(ClientListenerRegistry.isFailoverOnly(0x10));
   }

   @Test
   public void testFailoverCombinedWithEntryInterests() {
      // A listener combining failover with entry annotations still gets its entry events
      assertEquals(Set.of(CacheEntryCreated.class, CacheEntryExpired.class),
                   ClientListenerRegistry.listenerFilterAnnotations(0x10 | 0x01 | 0x08));
      assertFalse(ClientListenerRegistry.isFailoverOnly(0x10 | 0x01));
   }

   @Test
   public void testInterestsSelectEntryEvents() {
      assertEquals(Set.of(CacheEntryCreated.class, CacheEntryExpired.class),
                   ClientListenerRegistry.listenerFilterAnnotations(0x01 | 0x08));
      assertEquals(Set.of(CacheEntryModified.class, CacheEntryRemoved.class, CacheEntryExpired.class),
                   ClientListenerRegistry.listenerFilterAnnotations(14));
   }
}
