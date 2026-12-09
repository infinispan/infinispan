package org.infinispan.testing.jupiter;

import java.lang.reflect.Method;

import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolver;

/**
 * Jupiter counterpart of TestNG's {@link Method} parameter injection.
 * <p>
 * Lets test methods that are shared while migrating a class from TestNG to JUnit Jupiter keep their
 * {@code java.lang.reflect.Method} parameter: TestNG injects it natively, Jupiter resolves it through this extension.
 */
public class InfinispanTestExtension implements ParameterResolver {

   @Override
   public boolean supportsParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
      return parameterContext.getParameter().getType() == Method.class;
   }

   @Override
   public Object resolveParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
      return extensionContext.getTestMethod()
            .orElseThrow(() -> new IllegalStateException(
                  "Method parameter is only supported on test methods: " + extensionContext.getDisplayName()));
   }
}
