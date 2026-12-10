package org.infinispan.core.test.jupiter;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a field for injection of an {@link InfinispanContext}.
 * <p>
 * The annotated field must be of type {@link InfinispanContext} and can be
 * either static (shared across all tests) or instance-level (per-test).
 * <p>
 * The annotation is optional: the extensions inject every field whose type is
 * {@link InfinispanContext} (or {@link XSiteContext} in cross-site tests), so
 * it is only needed to document why the field is there or to fail fast on a
 * field of the wrong type. Test methods can also declare an
 * {@link InfinispanContext} parameter to receive a context which is not shared
 * across test methods; that is the recommended style when tests need to be
 * certain they only see their own state.
 *
 * @since 16.2
 */
@Target({ElementType.FIELD, ElementType.PARAMETER})
@Retention(RetentionPolicy.RUNTIME)
public @interface InfinispanResource {
}
