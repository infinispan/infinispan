package org.infinispan.xsite.irac;

import org.infinispan.container.versioning.irac.IracEntryVersion;
import org.infinispan.metadata.impl.IracMetadata;

/**
 * The metadata of the update tracked by an {@link IracManagerKeyState}.
 *
 * @param version        The {@link IracEntryVersion} written by the update, or {@code null} if unknown.
 * @param entryMetadata  The {@link IracMetadata} of the entry received from the previous owner, if the entry has a
 *                       lifespan, or {@code null} otherwise.
 * @param expirationTime The wall clock time, in milliseconds, when the entry received from the previous owner
 *                       expires, or a negative value if unknown.
 * @since 16.4
 */
public record KeyStateMetadata(IracEntryVersion version, IracMetadata entryMetadata, long expirationTime) {

   /**
    * The metadata of an update whose version is unknown.
    */
   public static final KeyStateMetadata UNKNOWN = new KeyStateMetadata(null, null, -1);

   /**
    * @param version The {@link IracEntryVersion} written by the update, or {@code null} if unknown.
    * @return The metadata of an update tracked by this node.
    */
   public static KeyStateMetadata tracked(IracEntryVersion version) {
      return version == null ? UNKNOWN : new KeyStateMetadata(version, null, -1);
   }

   /**
    * @param entryMetadata  The {@link IracMetadata} of the entry received from the previous owner, or {@code null}.
    * @param expirationTime The wall clock time, in milliseconds, when the entry expires, or a negative value if
    *                       unknown.
    * @return The metadata of an update received from the previous owner, with the version in {@code entryMetadata}.
    */
   public static KeyStateMetadata received(IracMetadata entryMetadata, long expirationTime) {
      return entryMetadata == null ?
            UNKNOWN :
            new KeyStateMetadata(entryMetadata.getVersion(), entryMetadata, expirationTime);
   }

   /**
    * @return {@code true} if the lifespan of the entry was received from the previous owner.
    */
   public boolean hasReceivedLifespan() {
      return entryMetadata != null && expirationTime >= 0;
   }
}
