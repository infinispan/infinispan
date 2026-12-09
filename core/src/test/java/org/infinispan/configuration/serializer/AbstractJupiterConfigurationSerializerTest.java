package org.infinispan.configuration.serializer;

import java.io.IOException;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * JUnit Jupiter binding for {@link AbstractConfigurationSerializerTest}.
 * <p>
 * The shared logic lives in the framework-neutral superclass; this class only carries the Jupiter annotations, so the
 * class can be extended by both TestNG and JUnit Jupiter test classes without being executed by both engines.
 */
public abstract class AbstractJupiterConfigurationSerializerTest extends AbstractConfigurationSerializerTest {

   @Override
   @ParameterizedTest
   @MethodSource("configurationFiles")
   public void configurationSerializationTest(Parameter parameter) throws IOException {
      super.configurationSerializationTest(parameter);
   }
}
