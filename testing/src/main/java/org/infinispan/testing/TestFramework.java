package org.infinispan.testing;

import java.lang.reflect.Method;
import java.util.HashSet;
import java.util.Set;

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
      boolean[] found = new boolean[2];
      scan(testClass, new HashSet<>(), found);
      boolean testng = found[0];
      boolean jupiter = found[1];
      if (testng && jupiter) {
         throw new IllegalStateException("Test class " + testClass.getName()
               + " declares both TestNG and JUnit Jupiter test methods; it would be executed by both engines");
      }
      return jupiter ? JUPITER : TESTNG;
   }

   private static void scan(Class<?> type, Set<Class<?>> visited, boolean[] found) {
      if (type == null || type == Object.class || !visited.add(type)) {
         return;
      }
      // Jupiter also runs @Test default methods declared on implemented interfaces
      scan(type.getSuperclass(), visited, found);
      for (Class<?> iface : type.getInterfaces()) {
         scan(iface, visited, found);
      }
      if (type.isAnnotationPresent(org.testng.annotations.Test.class)) {
         found[0] = true;
      }
      for (Method method : type.getDeclaredMethods()) {
         if (method.isAnnotationPresent(org.testng.annotations.Test.class)) {
            found[0] = true;
         }
         // @Test, @TestFactory, @TestTemplate, @RepeatedTest and @ParameterizedTest are all meta-annotated
         if (AnnotationSupport.isAnnotated(method, Testable.class)) {
            found[1] = true;
         }
      }
   }
}
