## Tech Stack
* **Java Version:** 25, use JAVA_HOME=/usr/lib/jvm/java-25-openjdk-amd64/ (compiler release target is 17 for embedded modules, 25 for server modules — see `maven.compiler.release` in the root pom.xml or in the module pom for overrides)
* **Build Tool:** Maven (Multi-module)
* **Key Frameworks:** JUnit 5, AssertJ

## Project Architecture

* **build/bom:** BOM to be used by other projects to set versions for Infinispan-specific dependencies
* **build/configuration:** dependency versions, configuration and branding properties.
* **api:** Common API. Depended on by almost every other module.
* **commons/all:** Shared utilities. Low-level helpers used across modules.
* **core:** Core implementation for embedded caches. Most modules depend on this.
* **counter:** Clustered counters implementation. Depends on core.
* **lock:** Clustered lock implementation. Depends on core.
* **multimap:** Multimap implementation. Depends on core.
* **query:** Embedded query implementation. Depends on core and Hibernate Search.
* **client/hotrod-client:** Hot Rod client. Independent of server modules.
* **server/core:** Base server module. Foundation for all protocol modules.
* **server/resp:** Server module implementing the Redis protocol. Depends on server/core.
* **server/memcached:** Server module implementing the Memcached protocol. Depends on server/core.
* **server/hotrod:** Server module implementing the Hot Rod protocol. Depends on server/core.
* **server/router:** Server module implementing the single-port router. Depends on protocol modules.
* **server/runtime:** Server integration module that aggregates all protocol modules — build this to test end-to-end server changes.
* **server/tests:** Server integration testsuite. Used for verifying that the modules work together as well as ensuring codepaths work when authorization is applied.

## Common Build Commands
* **Full build (skip tests):** `mvn install -DskipTests -Dcheckstyle.skip`
* **Build a single module:** `mvn install -pl core -DskipTests -Dcheckstyle.skip`
* **Build a module and its dependencies:** `mvn install -pl server/runtime -am -DskipTests -Dcheckstyle.skip`
* **Suspected stale SNAPSHOTs in `~/.m2`:** partial/subset builds accumulate stale SNAPSHOT poms and jars in the local repository, which cause misleading downstream failures (missing transitive dependencies, half-regenerated ANTLR sources, compile errors in modules you did not touch). Always rebuild the module *and all of its dependencies* from a clean state: `mvn clean install -pl <module> -am -DskipTests -Dcheckstyle.skip`
* **Run a single test class:** `mvn verify -pl core -Dtest=SomeTest`
* **Run a single integration test:** `mvn verify -pl server/tests -Dit.test=SomeTestIT`
* **Run a single test method:** `mvn verify -pl core -Dtest=SomeTest#testMethod`
* **Format code before committing:** `mvn spotless:apply`

## CI Change Detection

The Build workflow uses `.github/actions/detect-changes` to classify changes as `full`, `docs-only`, or `skip`; the Test workflow reuses the action for trusted pull-request validation.
Maintain the shared glob lists in `.github/actions/detect-changes/detect-changes.sh` when changing file exclusions.
Build publishes the classification as the `build-type` artifact for push builds in the Test workflow.
For pull requests, Test recomputes the classification from the trusted default branch and GitHub file metadata, requiring exactly one associated pull request whose head repository, ref, SHA and base match the triggering run.
Required checks must still report a result when work is skipped, but a skip is only published after a successful source run.
Run the detector regression tests with `bash .github/actions/detect-changes/test-detect-changes.sh`, and the report-side tests with `bash .github/actions/detect-changes/test-report-scripts.sh`. `bash .github/actions/detect-changes/test-report-mutations.sh` reverts each report-side fix in a copy of the tree and asserts the fixtures go red, so a fixture that passes either way is caught.

## Architecture
When you need to understand the internal architecture (interceptor chain, component lifecycle, clustering, persistence, marshalling, etc.), read the documentation in `documentation/src/main/asciidoc/titles/architecture/` — start with `stories/assembly_architecture.adoc` for the topic index.

## Module-specific instructions
When working in a specific module, check for an AI-CODE.md in that module's directory for additional guidelines.

## Clustered Mode and Concurrency Checklist

Before writing or modifying any code that interacts with the cache, you MUST evaluate the following. Not every feature or fix will require action on all points, but the check itself is mandatory.

### Clustered mode
Infinispan is a distributed cache. Code that works on a single node may fail in a cluster.
- **Does this code run in a clustered environment?** Commands are serialized and sent to backup owners. Any lambda or function passed to `cache.compute()`, `cache.merge()`, or similar operations will be marshalled via ProtoStream.
- **Are all captured objects marshallable?** Lambdas that capture non-marshallable objects (e.g. `SerializationContextImpl`, `ComponentRegistry`, iterators, streams) will cause `MarshallingException` on backup nodes even though they work locally.
- **If a function needs infrastructure on the remote node**, use a named `@ProtoTypeId` class with `@Inject` and register it in the appropriate `SerializationContextInitializer`. Follow existing patterns like `EmbeddedQuery.DeleteFunction` or `UpdateQueryHelper.UpdateBiFunction`. Remember that `BiFunctionMapper`/`FunctionMapper` wrap functions used with encoded caches; injection must propagate through these wrappers.

### Concurrency
- **Is this operation atomic?** Prefer `cache.compute()` or `cache.replace(key, oldValue, newValue)` (CAS) over `cache.get()` + `cache.put()` to avoid race conditions when multiple threads or nodes access the same key.
- **Does the code handle concurrent access to shared state?** Check for thread-safety of any mutable state captured in lambdas or shared across operations.
- **For batch operations over multiple keys**, consider using `CompletionStages.performConcurrently()` with a bounded concurrency level (see `CQDelete` for the pattern).

### Test coverage for clustering and marshalling
- **Embedded tests** must cover the logic at the unit/integration level.
- **Remote/server tests** (Hot Rod) must verify the feature works end-to-end through the protocol layer.
- **Clustered tests** must verify the feature works with multiple nodes (replication, distribution). If only single-node tests exist, the feature is not validated for production use.
- **Marshalling**: any new `@ProtoTypeId` class or command must be tested for correct serialization/deserialization, especially when carrying complex or heterogeneous data.

## Development Standards
* **Style:** Functional programming patterns where possible; use Records for DTOs.
* **Javadocs:** Required for public API classes and methods. Optional for internal code (but encouraged where they help developers). Unnecessary for test classes and methods.
* **Testing:** Aim for 75% coverage as a guideline, not a hard target. Focus test effort on meaningful logic and edge cases — do not work too hard to cover boilerplate exception handlers and trivial branches. Enable coverage collection with Jacoco using the `-Pcoverage` maven profile.
* **Coding style:** Avoid checkstyle checks using `-Dcheckstyle.skip` and focus on implementation. Use `mvn spotless:apply` to format the code before committing.
* **Commit logs:** commit logs must always start with a line at the top formatted as `[#00000] Summary`.
* **PRs:** Use the pull request template in `.github/pull_request_template.md` for PR descriptions.
* **Git branches:** branches should always be named `issueid/issue_summary` and use `origin/main` as the upstream

## Development Platform
* **Issues:** Use GitHub issue types (Bug, Feature, Task, Epic) instead of labels for classification. Each type has a template in `.github/ISSUE_TEMPLATE/` that must be filled in when opening issues.

## Rolling Upgrade Compatibility

When adding new Hot Rod commands, REST endpoints, or protocol changes, you **must** update the rolling upgrade compatibility config:

**File:** `server/rollingupgradetests/src/test/resources/compatibility.json`

Rolling upgrade tests run against older Infinispan server versions. If new tests exercise commands that didn't exist in older versions, those tests will fail. Update `compatibility.json` to exclude the specific older versions that don't support the new functionality.

## Related projects

* **Benchmarks:** Performance (JMH) benchmarks live in the separate ../infinispan-benchmarks repository (e.g. its `query/` module for query benchmarks) — never in this repository.
* **Operator:** The Infinispan Operator source code is in ../infinispan-operator
* **Website:** The Infinispan website source code is in ../infinispan.github.io
* **ProtoStream:** The ProtoStream source code is in ../protostream
* **Console:** The Infinispan Console source code is in ../infinispan-console
* **C++ client:** The C++ client source code is in ../infinispan-cpp-client
* **JS client:** The JS Hot Rod client source code is in ../infinispan-js-client
* **Go client:** The Go Hot Rod client source code is in ../infinispan-go-client
* **.NET client:** The .NET Core client source code is in ../Infinispan.Hotrod.Core
* **Python client:** The Python Hot Rod client source code is in ../infinispan-python-client
* **Tutorials:** The Infinispan simple tutorials source code is in ../infinispan-simple-tutorials

