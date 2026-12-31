# Testing Instructions

## Test Frameworks by Module

Infinispan uses two test frameworks depending on the module:

| Module Type                | Framework              | Base Classes                                          | Test Naming |
|----------------------------|------------------------|-------------------------------------------------------|-------------|
| Core / embedded modules    | TestNG → JUnit Jupiter | `SingleCacheManagerTest`, `MultipleCacheManagersTest` | `*Test`     |
| Server / integration tests | JUnit Jupiter          | `InfinispanServerExtension` via `@RegisterExtension`  | `*IT`       |

Both frameworks are bridged via `org.junit.support:testng-engine` so Maven can run everything through the JUnit Platform.
New tests should use JUnit Jupiter; TestNG remains only for test classes that have not been migrated yet. See
"Migrating Embedded Tests to JUnit Jupiter" below.

## Migrating Embedded Tests to JUnit Jupiter

Embedded tests are being migrated from TestNG to Jupiter module by module (tracked in #18742; this section is temporary
and will be removed when the migration completes). The shared base classes
(`AbstractInfinispanTest`, `AbstractCacheTest`, `SingleCacheManagerTest`, `MultipleCacheManagersTest`) are
**dual-mode**: they carry the lifecycle annotations of both frameworks, plus `@TestInstance(PER_CLASS)` (the Jupiter
equivalent of TestNG's one-instance-per-class model) and `@ExtendWith(InfinispanTestExtension.class)`. TestNG-only
annotations (`@Listeners`, `@TestSelector`, `@Factory`) stay on the classes and are ignored by Jupiter.

Use `org.infinispan.testing.TestFramework.detect(Class)` for the few code paths that annotations cannot express.
A class must never declare both TestNG and Jupiter test methods: it would be executed twice, so `detect()` fails fast.

Migrating a class hierarchy (do the whole hierarchy at once):

- Remove the class-level TestNG `@Test(groups = ..., testName = ...)` and add Jupiter `@Test` to every test method.
- Map groups to Jupiter tags: `@Tag("functional")`/`@Tag("unit")`, or the annotations in
  `org.infinispan.testing.jupiter.tags` (`@Smoke`, `@Stress`, `@Unstable`, ...).
- Map `@BeforeClass`/`@AfterClass`/`@BeforeMethod`/`@AfterMethod` to `@BeforeAll`/`@AfterAll`/`@BeforeEach`/`@AfterEach`.
- `java.lang.reflect.Method` parameters keep working (resolved by `InfinispanTestExtension`); `@DataProvider`
  becomes `@ParameterizedTest` + `@MethodSource`.
- In the module `pom.xml`, override the surefire `<groups>`/`<excludedGroups>` configuration with
  `${defaultJUnitGroups}`/`${defaultExcludedJUnitGroups}` (see `counter/pom.xml`) so tag-based filtering applies;
  otherwise `unstable`/`stress` tagged tests run in the default build.
- Not yet available for Jupiter tests: `@Factory` fan-out (`@InCacheMode`/`@InTransactionMode`), `@TestSelector`
  filters/interceptors, `@FeatureCondition`, and TestNG `testName` reporting.
- For a **shared abstract test class**, keep the implementation in a framework-neutral base (data provider included)
  and add one thin annotated subclass per engine, e.g. `AbstractConfigurationSerializerTest` with
  `AbstractTestNGConfigurationSerializerTest` / `AbstractJupiterConfigurationSerializerTest`. Never put both engines'
  test annotations on the same method: each engine would execute it for the other engine's subclasses too.

`counter` is the pilot module and is now fully migrated, including `ConfigurationSerializerTest` via the split base
classes described above.


## Mandatory: Clustered and Marshalling Test Coverage

Every feature or fix that interacts with the cache MUST be evaluated for the following test coverage. Not every change needs all levels, but the evaluation is mandatory.

### Clustered tests
If the feature involves cache operations, commands, or functions that are sent across nodes, you MUST have clustered tests (`MultipleCacheManagersTest` with 2+ nodes). Single-node tests alone do NOT validate that marshalling, replication, and backup operations work correctly. Use `CacheMode.DIST_SYNC` or `CacheMode.REPL_SYNC` to catch clustering issues.

### Marshalling tests
Any new `@ProtoTypeId` class, command, or marshallable function MUST be tested for correct serialization/deserialization. This includes:
- Functions passed to `cache.compute()`, `cache.merge()`, or CacheStream operations
- New commands or command parameters
- Classes carrying heterogeneous data (e.g. `Map<String, Object>` via `MarshallableMap`)

### Remote/server tests
Features exposed via Hot Rod or REST MUST have server integration tests (`server/tests/`) that verify the end-to-end path through the protocol layer. The test hierarchy for query features is: `QueryStringTest` (embedded) -> `RemoteQueryStringTest` (remote) -> `HotRodCacheQueries` (server/native).

## Writing Core (Embedded) Tests

### Base Classes

Choose the right base class in `org.infinispan.test`:

- **`SingleCacheManagerTest`** — tests that need one embedded cache manager. Override `createCacheManager()` to configure it.
- **`MultipleCacheManagersTest`** — tests that need a cluster. Override `createCacheManagers()` to set up multiple nodes. Supports `@Factory` for parameterized runs across cache modes, transaction modes, etc.
- **`AbstractInfinispanTest`** — low-level base if you don't need a cache manager at all.

### Example: Single Cache Manager Test

```java
@Test(groups = "functional", testName = "MyFeatureTest")
public class MyFeatureTest extends SingleCacheManagerTest {

   @Override
   protected EmbeddedCacheManager createCacheManager() throws Exception {
      return TestCacheManagerFactory.createCacheManager(
         TestCacheManagerFactory.getDefaultCacheConfiguration(false)
      );
   }

   public void testSomething() {
      cache().put("key", "value");
      assertEquals("value", cache().get("key"));
   }
}
```

### Example: Clustered Test

```java
@Test(groups = "functional", testName = "MyClusteredTest")
public class MyClusteredTest extends MultipleCacheManagersTest {

   @Override
   protected void createCacheManagers() throws Throwable {
      ConfigurationBuilder cfg = getDefaultClusteredCacheConfig(CacheMode.DIST_SYNC, false);
      createClusteredCaches(2, cfg);
   }

   public void testReplication() {
      cache(0).put("key", "value");
      assertEquals("value", cache(1).get("key"));
   }
}
```

### TestNG Groups

Always annotate tests with a group. Common groups:
- `"functional"` — standard functional tests (default CI)
- `"unit"` — unit tests (default CI)
- `"stress"` — stress/performance tests (excluded from default CI, run with `-Ptest-stress`)
- `"unstable"` — known flaky tests (excluded from default CI)
- `"xsite"` — cross-site replication tests

### Key Utilities

- **`TestCacheManagerFactory`** — create pre-configured cache managers for tests
- **`TestingUtil`** — 300+ utility methods: `extractComponent()`, `killCacheManagers()`, `waitForRehashToComplete()`, etc.
- **`eventually()`** — poll-based assertions with timeout (from `AbstractInfinispanTest`)
- **`fork()`** — run tasks in test executor for concurrent test scenarios

### Cleanup

- Default: cleanup after each test method
- Use `@CleanupAfterTest` on the class to clean up only after the entire test class completes
- Use `@CleanupAfterMethod` to make method-level cleanup explicit

## Writing Server (Integration) Tests

Server tests live in `server/tests/` and use JUnit Jupiter with the Infinispan server test driver.

### Server Test Driver

```java
public class MyServerIT {

   @RegisterExtension
   static InfinispanServerExtension SERVER = InfinispanServerExtensionBuilder
       .config("infinispan.xml")
       .numServers(2)
       .build();

   @Test
   public void testCacheViaHotRod() {
      RemoteCache<String, String> cache = SERVER.hotrod().create();
      cache.put("key", "value");
      assertEquals("value", cache.get("key"));
   }
}
```

### Multi-Protocol Client Access

The `TestClient` object provides access to all protocols:
- `SERVER.hotrod()` — Hot Rod client
- `SERVER.rest()` — REST client
- `SERVER.resp()` — RESP (Redis) client
- `SERVER.memcached()` — Memcached client
- `SERVER.jmx()` — JMX client

### Server Run Modes

- **`CONTAINER`** — runs server in Docker or Podman (default for CI; enable Podman via `-Ppodman`, defaults to Docker)
- **`FORKED`** — runs server in a forked JVM process

#### Running with rootless Podman

The `CONTAINER` driver connects to servers using the container's bridge IP (see `InfinispanGenericContainer.getIpAddress()`), not mapped ports. With rootless Podman the bridge network lives in a separate network namespace, so the host cannot reach those IPs and tests fail with `ConnectTimeoutException` (e.g. `/10.89.0.2:11222`).

Use `bin/run-in-podman.sh` to run the whole Maven build inside Podman's rootless network namespace. It prefixes the command with the needed setup and adds `-Ppodman` unless you already passed it:

```bash
bin/run-in-podman.sh mvn verify -pl server/tests -Dit.test=MyTestIT
```

The script is equivalent to:

```bash
podman unshare --rootless-netns mvn -Dmaven.repo.local=$HOME/.m2/repository -Duser.home=$HOME -Ppodman verify -pl server/tests -Dit.test=MyTestIT
```

- `-Ppodman` sets `DOCKER_HOST` and `TESTCONTAINERS_RYUK_DISABLED` for Testcontainers.
- `-Dmaven.repo.local` and `-Duser.home` are required because inside `podman unshare` Maven runs as uid 0 and would otherwise look for `/root/.m2`. The script sets `maven.repo.local` to `~/.m2/repository` unless you pass your own.
- The Podman API socket must be running (`systemctl --user enable --now podman.socket`).
- Wrap the `mvn` process, **not** the forked test JVM (e.g. through a custom `-Djvm=` script). The forked JVM reports back to Maven over a localhost socket, which does not exist across namespaces, so the build hangs.

### Server Test Configuration

Place server XML configurations in `server/tests/src/test/resources/configuration/`.

### JUnit Tags

For JUnit Jupiter tests, use the tag annotations from `org.infinispan.testing.jupiter.tags`:
- `@Smoke` (`smoke`) — smoke tests
- `@Stress` (`stress`) — stress tests
- `@Unstable` (`unstable`) — known flaky tests
- `@Profiling` (`profiling`) — profiling tests
- `@Fuzz`, `@Database`, `@Persistence`, `@Security`, `@Resilience`, `@Cli` — feature areas

A source file holds a single `@FuzzTest` method, nested classes included. Jazzer fuzzes one target per JVM and skips
the others, and the `fuzz` profile runs each top-level class in its own JVM. Checkstyle enforces this. Crash
inputs that must replay in every build go in `src/test/resources/<package>/<Class>Inputs/<method>/`. Fuzzing reads
and extends the corpus in `.cifuzz-corpus/<class>/<method>/`, so a later run starts from the coverage an earlier one
reached.

Tags declared on a superclass apply to its subclasses. TestNG groups and Jupiter tags are filtered through the module's
surefire `<groups>`/`<excludedGroups>` configuration (`${defaultJUnitGroups}`/`${defaultExcludedJUnitGroups}` in
migrated modules).

## Debugging Container Tests

To debug a test running inside a container:

1. Start your IDE debugger in **listening/server mode** on port **5005**
2. Set breakpoints
3. Run the test with the debug system property:

```bash
mvn verify -pl server/tests -Dit.test=MyTestIT -Dorg.infinispan.test.server.container.debug=0
```

The value (`0`) is the index of the container to debug (0 for the first server).

### Other Container Properties

- `org.infinispan.test.server.container.timeoutSeconds` — container startup timeout
- `org.infinispan.test.server.container.memory` — container memory limit
- `org.infinispan.test.server.container.ulimit` — resource limits

## Running Tests

```bash
# Run all tests in a module
mvn verify -pl core -Dcheckstyle.skip

# Run a single test class
mvn verify -pl core -Dtest=MyFeatureTest -Dcheckstyle.skip

# Run a single test method
mvn verify -pl core -Dtest=MyFeatureTest#testSomething -Dcheckstyle.skip

# Run server integration tests
mvn verify -pl server/tests -Dit.test=MyServerIT -Dcheckstyle.skip

# Run only smoke tests
mvn verify -pl core -Psmoke -Dcheckstyle.skip

# Run stress tests (excluded by default)
mvn verify -pl core -Ptest-stress -Dcheckstyle.skip
```

## Performance benchmarks
Performance benchmarks are NOT part of this repository. They live in the sibling `../infinispan-benchmarks` repository (JMH modules, one per subsystem — e.g. `query/` for query benchmarks). Put any new benchmark there.
