package org.infinispan.server.hotrod;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Set;

import org.infinispan.notifications.cachelistener.annotation.CacheEntryCreated;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryExpired;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryModified;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryRemoved;
import org.infinispan.test.AbstractInfinispanTest;
import org.testng.annotations.Test;

@Test(groups = "unit", testName = "server.hotrod.ClientListenerRegistryTest")
public class ClientListenerRegistryTest extends AbstractInfinispanTest {

   @Test
   public void testNoInterestsMeansNoEntryEvents() {
      // A failover-only listener sends listenerInterests == 0 and must not
      // be registered for entry events
      assertEquals(Set.of(), ClientListenerRegistry.listenerFilterAnnotations(0, HotRodVersion.HOTROD_30.getVersion()));
      assertEquals(Set.of(), ClientListenerRegistry.listenerFilterAnnotations(0, HotRodVersion.HOTROD_26.getVersion()));
   }

   @Test
   public void testLegacyClientsWithoutInterestsGetAllEntryEvents() {
      // Clients older than Hot Rod 2.6 do not send listenerInterests
      assertEquals(Set.of(CacheEntryCreated.class, CacheEntryModified.class,
                          CacheEntryRemoved.class, CacheEntryExpired.class),
                   ClientListenerRegistry.listenerFilterAnnotations(0, HotRodVersion.HOTROD_25.getVersion()));
   }

   @Test
   public void testInterestsSelectEntryEvents() {
      assertEquals(Set.of(CacheEntryCreated.class, CacheEntryExpired.class),
                   ClientListenerRegistry.listenerFilterAnnotations(0x01 | 0x08, HotRodVersion.HOTROD_30.getVersion()));
      assertEquals(Set.of(CacheEntryModified.class, CacheEntryRemoved.class, CacheEntryExpired.class),
                   ClientListenerRegistry.listenerFilterAnnotations(14, HotRodVersion.HOTROD_30.getVersion()));
   }
}
