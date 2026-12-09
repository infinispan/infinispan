package org.infinispan.testing;

import java.lang.reflect.Method;

import org.junit.platform.commons.annotation.Testable;
import org.junit.platform.commons.support.AnnotationSupport;

/**
 * Detects which test framework a test class is written for.
 * <p>
 * Infinispan is migrating its embedded tests from TestNG to JUnit Jupiter incrementally. The shared base classes
 * (e.g. {@link org.infinispan.test.AbstractInfinispanTest}) are annotated with the lifecycle annotations of both
 * frameworks, so each engine only picks up its own annotations. This helper is for the few code paths that cannot be
 * expressed with annotations (e.g. TestNG keeps test instances alive forever and Jupiter does not) and to fail fast if
 * a class accidentally declares tests for both engines, which would make it run twice.
 */
public enum TestFramework {
   TESTNG,
   JUPITER;

   /**
    * @return the framework the given test class is written for; defaults to {@link #TESTNG} for classes that do not
    * declare any test method, preserving the historical behaviour.
    * @throws IllegalStateException if the class declares both TestNG and Jupiter test methods
    */
   public static TestFramework detect(Class<?> testClass) {
      boolean testng = false;
      boolean jupiter = false;
      for (Class<?> clazz = testClass; clazz != null && clazz != Object.class; clazz = clazz.getSuperclass()) {
         if (clazz.isAnnotationPresent(org.testng.annotations.Test.class)) {
            testng = true;
         }
         for (Method method : clazz.getDeclaredMethods()) {
            if (method.isAnnotationPresent(org.testng.annotations.Test.class)) {
               testng = true;
            }
            // @Test, @TestFactory, @TestTemplate, @RepeatedTest and @ParameterizedTest are all meta-annotated
            if (AnnotationSupport.isAnnotated(method, Testable.class)) {
               jupiter = true;
            }
         }
      }
      if (testng && jupiter) {
         throw new IllegalStateException("Test class " + testClass.getName()
               + " declares both TestNG and JUnit Jupiter test methods; it would be executed by both engines");
      }
      return jupiter ? JUPITER : TESTNG;
   }
}
