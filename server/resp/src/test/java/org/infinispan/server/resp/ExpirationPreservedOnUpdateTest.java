package org.infinispan.server.resp;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.testng.annotations.Test;

import io.lettuce.core.Range;
import io.lettuce.core.api.sync.RedisCommands;

/**
 * Verifies that updating the contents of a key does not drop the expiration metadata, as Redis does.
 *
 * @see <a href="https://github.com/infinispan/infinispan/issues/18833">ZREM and HDEL remove existing key TTL</a>
 */
@Test(groups = "functional", testName = "server.resp.ExpirationPreservedOnUpdateTest")
public class ExpirationPreservedOnUpdateTest extends SingleNodeRespBaseTest {

   private static final long TTL_SECONDS = 300;
   private static final long TTL_MILLIS = TTL_SECONDS * 1000;

   @Override
   public Object[] factory() {
      return new Object[] {
            new ExpirationPreservedOnUpdateTest(),
            new ExpirationPreservedOnUpdateTest().withAuthorization(),
      };
   }

   public void testHashDeleteKeepsExpiration() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "hdel-ttl";

      redis.hset(key, Map.of("field1", "value1", "field2", "value2"));
      expire(redis, key);

      // Removing an existing field keeps the expiration.
      assertThat(redis.hdel(key, "field1")).isEqualTo(1);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      // A removal returning 0 must not modify the expiration either.
      assertThat(redis.hdel(key, "nonexistent")).isEqualTo(0);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      // The key is still a hash with the remaining field.
      assertThat(redis.hgetall(key)).containsExactly(Map.entry("field2", "value2"));
   }

   public void testSortedSetRemoveKeepsExpiration() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "zrem-ttl";

      redis.zadd(key, 1, "member1");
      redis.zadd(key, 2, "member2");
      expire(redis, key);

      assertThat(redis.zrem(key, "member1")).isEqualTo(1);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.zrem(key, "nonexistent")).isEqualTo(0);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.zrange(key, 0, -1)).containsExactly("member2");
   }

   public void testHashDeleteDoesNotPostponeDeadline() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "hdel-deadline";

      redis.hset(key, Map.of("field1", "value1", "field2", "value2"));
      expire(redis, key);

      timeService.advance(TTL_MILLIS / 2);
      assertThat(redis.hdel(key, "field1")).isEqualTo(1);
      assertThat(redis.hdel(key, "nonexistent")).isEqualTo(0);

      // The deadline is the same as before the updates.
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS / 2);

      timeService.advance(TTL_MILLIS / 2 + 1);
      assertThat(redis.exists(key)).isEqualTo(0);
      assertThat(redis.ttl(key)).isEqualTo(-2);
   }

   public void testSortedSetRemoveDoesNotPostponeDeadline() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "zrem-deadline";

      redis.zadd(key, 1, "member1");
      redis.zadd(key, 2, "member2");
      expire(redis, key);

      timeService.advance(TTL_MILLIS / 2);
      assertThat(redis.zrem(key, "member1")).isEqualTo(1);
      assertThat(redis.zrem(key, "nonexistent")).isEqualTo(0);

      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS / 2);

      timeService.advance(TTL_MILLIS / 2 + 1);
      assertThat(redis.exists(key)).isEqualTo(0);
      assertThat(redis.ttl(key)).isEqualTo(-2);
   }

   public void testRemovingLastElementDeletesKey() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String hash = "last-element-hash";
      String sortedSet = "last-element-zset";

      redis.hset(hash, Map.of("field1", "value1"));
      redis.zadd(sortedSet, 1, "member1");
      expire(redis, hash);
      expire(redis, sortedSet);

      assertThat(redis.hdel(hash, "field1")).isEqualTo(1);
      assertThat(redis.zrem(sortedSet, "member1")).isEqualTo(1);

      assertThat(redis.exists(hash)).isEqualTo(0);
      assertThat(redis.exists(sortedSet)).isEqualTo(0);
      assertThat(redis.ttl(hash)).isEqualTo(-2);
      assertThat(redis.ttl(sortedSet)).isEqualTo(-2);
   }

   public void testHashWriteOperationsKeepExpiration() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "hash-writes";

      redis.hset(key, Map.of("field1", "value1", "counter", "1"));
      expire(redis, key);

      assertThat(redis.hset(key, "field2", "value2")).isTrue();
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.hset(key, "field1", "other")).isFalse();
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.hincrby(key, "counter", 2)).isEqualTo(3);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.hsetnx(key, "field3", "value3")).isTrue();
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);
   }

   public void testSortedSetWriteOperationsKeepExpiration() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "zset-writes";

      redis.zadd(key, 1, "member1");
      redis.zadd(key, 2, "member2");
      redis.zadd(key, 3, "member3");
      expire(redis, key);

      assertThat(redis.zadd(key, 4, "member4")).isEqualTo(1);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.zincrby(key, 1, "member1")).isEqualTo(2);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.zpopmin(key).getValue()).isEqualTo("member1");
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.zremrangebyscore(key, Range.create(4, 4))).isEqualTo(1);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.zremrangebyrank(key, 0, 0)).isEqualTo(1);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);
   }

   public void testListWriteOperationsKeepExpiration() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "list-writes";

      redis.rpush(key, "e1", "e2", "e3", "e4");
      expire(redis, key);

      assertThat(redis.rpush(key, "e5")).isEqualTo(5);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.lpop(key)).isEqualTo("e1");
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.lrem(key, 1, "e2")).isEqualTo(1);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.lset(key, 0, "other")).isEqualTo("OK");
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.linsert(key, true, "other", "before")).isEqualTo(4);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.ltrim(key, 0, 1)).isEqualTo("OK");
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);
   }

   public void testSetWriteOperationsKeepExpiration() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "set-writes";

      redis.sadd(key, "e1", "e2", "e3");
      expire(redis, key);

      assertThat(redis.sadd(key, "e4")).isEqualTo(1);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.srem(key, "e1")).isEqualTo(1);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.srem(key, "nonexistent")).isEqualTo(0);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);

      assertThat(redis.spop(key)).isNotNull();
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);
   }

   public void testUpdatesKeepKeysWithoutExpirationPersistent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String hash = "no-ttl-hash";
      String sortedSet = "no-ttl-zset";

      redis.hset(hash, Map.of("field1", "value1", "field2", "value2"));
      redis.zadd(sortedSet, 1, "member1");
      redis.zadd(sortedSet, 2, "member2");

      assertThat(redis.hdel(hash, "field1")).isEqualTo(1);
      assertThat(redis.zrem(sortedSet, "member1")).isEqualTo(1);

      assertThat(redis.ttl(hash)).isEqualTo(-1);
      assertThat(redis.ttl(sortedSet)).isEqualTo(-1);
   }

   public void testPersistAfterUpdate() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "persist-after-update";

      redis.hset(key, Map.of("field1", "value1", "field2", "value2"));
      expire(redis, key);

      assertThat(redis.hdel(key, "field1")).isEqualTo(1);
      assertThat(redis.persist(key)).isTrue();
      assertThat(redis.ttl(key)).isEqualTo(-1);

      // PERSIST keeps the key a hash.
      assertThat(redis.type(key)).isEqualTo("hash");
      assertThat(redis.hgetall(key)).containsExactly(Map.entry("field2", "value2"));

      // Later updates must not resurrect the removed expiration.
      assertThat(redis.hset(key, "field3", "value3")).isTrue();
      assertThat(redis.ttl(key)).isEqualTo(-1);
   }

   public void testExpirationIsUpdatedAfterContentChanges() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "expire-after-update";

      redis.hset(key, Map.of("field1", "value1", "field2", "value2"));
      expire(redis, key);

      assertThat(redis.hdel(key, "field1")).isEqualTo(1);

      // EXPIRE still applies on top of an updated entry, restarting the deadline.
      assertThat(redis.expire(key, 2 * TTL_SECONDS)).isTrue();
      assertThat(redis.pttl(key)).isEqualTo(2 * TTL_MILLIS);

      timeService.advance(TTL_MILLIS);
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);
      assertThat(redis.hset(key, "field3", "value3")).isTrue();
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);
   }

   public void testStoreCommandsDiscardDestinationExpiration() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String source = "store-source";
      String destination = "store-destination";

      redis.zadd(source, 1, "member1");
      redis.zadd(destination, 1, "old");
      expire(redis, destination);

      // Overwriting the destination removes its expiration, as Redis does.
      assertThat(redis.zunionstore(destination, source)).isEqualTo(1);
      assertThat(redis.ttl(destination)).isEqualTo(-1);

      String setSource = "store-set-source";
      String setDestination = "store-set-destination";
      redis.sadd(setSource, "e1");
      redis.sadd(setDestination, "old");
      expire(redis, setDestination);

      assertThat(redis.sinterstore(setDestination, setSource)).isEqualTo(1);
      assertThat(redis.ttl(setDestination)).isEqualTo(-1);
   }

   private void expire(RedisCommands<String, String> redis, String key) {
      assertThat(redis.expire(key, TTL_SECONDS)).isTrue();
      assertThat(redis.pttl(key)).isEqualTo(TTL_MILLIS);
   }
}
