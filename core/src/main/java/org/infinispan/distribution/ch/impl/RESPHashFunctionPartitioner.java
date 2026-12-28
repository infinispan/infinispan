package org.infinispan.distribution.ch.impl;

import static org.infinispan.commons.logging.Log.CONFIG;

import org.infinispan.commons.hash.CRC16;
import org.infinispan.commons.hash.Hash;
import org.infinispan.commons.marshall.WrappedBytes;
import org.infinispan.commons.util.Util;

/**
 * Implementation of {@link HashFunctionPartitioner} using {@link CRC16} for use with RESP.
 * Note that RESP only has 14 bits worth of slots and uses remainder based bucket allocation.
 * Due to this we have to treat it as having only 14 bits for a hash
 * <p>
 * Keys containing a hash tag are hashed using only the content of the tag, so that keys sharing the same tag are
 * mapped to the same slot. See {@link #getHashForKey(Object)} for details.
 * </p>
 *
 * @since 15.0
 * @see HashFunctionPartitioner
 * @see <a href="https://redis.io/docs/reference/cluster-spec/#key-distribution-model">RESP key distribution</a>
 * @see <a href="https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#hash-tags">RESP hash tags</a>
 */
public class RESPHashFunctionPartitioner extends HashFunctionPartitioner {

   // RESP uses only 14 out of the 16 bits from the CRC16 hash.
   // See: https://redis.io/docs/reference/cluster-spec/#key-distribution-model
   private static final int HASH_BITS = 14;
   private static final int HASH_MASK = (1 << HASH_BITS) - 1;

   @Override
   public Hash getHash() {
      return CRC16.getInstance();
   }

   public static RESPHashFunctionPartitioner instance(int numSegments) {
      RESPHashFunctionPartitioner partitioner = new RESPHashFunctionPartitioner();
      partitioner.init(numSegments);
      return partitioner;
   }

   @Override
   protected void init(int numSegments) {
      if (!Util.isPow2(numSegments)) {
         throw CONFIG.respCacheSegmentSizePow2(numSegments);
      }
      super.init(numSegments);
   }

   @Override
   protected int bitsToUse() {
      return HASH_BITS;
   }

   /**
    * Computes the RESP slot of the key, following the RESP cluster specification, including hash tags.
    * <p>
    * If the key contains a <code>{</code> character followed by a <code>}</code> character with at least one byte
    * between them, only the bytes between the first <code>{</code> and the first <code>}</code> after it are hashed.
    * Otherwise, the whole key is hashed. For example, <code>{user1000}.following</code> and
    * <code>{user1000}.followers</code> both hash <code>user1000</code>, while <code>foo{}{bar}</code> hashes the
    * whole key.
    * </p>
    * <p>
    * This method is used both to compute the segment of a key and by the <code>CLUSTER KEYSLOT</code> command, so
    * the slot reported to clients always matches the actual routing.
    * </p>
    *
    * @param key the key bytes.
    * @return the slot of the key, between 0 and 16383.
    * @since 16.4
    * @see <a href="https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#hash-tags">RESP hash tags</a>
    */
   public static int keySlot(byte[] key) {
      return hashWithTag(key, 0, key.length);
   }

   /**
    * Computes the hash of the key using {@link #keySlot(byte[])} for <code>byte[]</code> and {@link WrappedBytes}
    * keys, so hash tags are taken into account.
    *
    * @param key the key.
    * @return the 14-bit hash of the key.
    */
   @Override
   public int getHashForKey(Object key) {
      if (key instanceof byte[] bytes) {
         return keySlot(bytes);
      }
      if (key instanceof WrappedBytes wrapped) {
         return hashWithTag(wrapped.getBytes(), wrapped.backArrayOffset(), wrapped.getLength());
      }
      return super.getHashForKey(key);
   }

   private static int hashWithTag(byte[] key, int offset, int length) {
      int end = offset + length;
      int start = indexOf(key, (byte) '{', offset, end);
      if (start >= 0) {
         int close = indexOf(key, (byte) '}', start + 1, end);
         // Only use the tag if it is closed and not empty.
         if (close > start + 1) {
            return CRC16.getInstance().hash(key, start + 1, close - start - 1) & HASH_MASK;
         }
      }
      return CRC16.getInstance().hash(key, offset, length) & HASH_MASK;
   }

   private static int indexOf(byte[] bytes, byte value, int from, int to) {
      for (int i = from; i < to; i++) {
         if (bytes[i] == value) {
            return i;
         }
      }
      return -1;
   }
}
