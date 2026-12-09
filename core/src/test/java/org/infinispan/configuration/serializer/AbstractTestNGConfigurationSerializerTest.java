package org.infinispan.configuration.serializer;

import java.io.IOException;

import org.testng.annotations.Test;

/**
 * TestNG binding for {@link AbstractConfigurationSerializerTest}.
 * <p>
 * The shared logic lives in the framework-neutral superclass; this class only carries the TestNG annotations, so the
 * class can be extended by both TestNG and JUnit Jupiter test classes without being executed by both engines.
 */
public abstract class AbstractTestNGConfigurationSerializerTest extends AbstractConfigurationSerializerTest {

   @Override
   @Test(dataProvider = "configurationFiles", groups = "functional")
   public void configurationSerializationTest(Parameter parameter) throws IOException {
      super.configurationSerializationTest(parameter);
   }
}
