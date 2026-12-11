package org.infinispan.testing;

import java.lang.annotation.Annotation;
import java.lang.reflect.AnnotatedElement;
import java.lang.reflect.Method;
import java.util.HashSet;
import java.util.Set;

/**
 * Detects which test framework a test class is written for.
 * <p>
 * Infinispan is migrating its embedded tests from TestNG to JUnit Jupiter incrementally. The shared base classes
 * (e.g. {@link org.infinispan.test.AbstractInfinispanTest}) are annotated with the lifecycle annotations of both
 * frameworks, so each engine only picks up its own annotations. This helper is for the few code paths that cannot be
 * expressed with annotations (e.g. TestNG keeps test instances alive forever and Jupiter does not) and to fail fast if
 * a class accidentally declares tests for both engines, which would make it run twice.
 * <p>
 * The annotations are matched by name rather than with direct class references: Jupiter-only modules do not have TestNG
 * on their test classpath (and TestNG-only modules may not have Jupiter), and loading this class must not fail there.
 */
public enum TestFramework {
   TESTNG,
   JUPITER;

   private static final String TESTNG_TEST = "org.testng.annotations.Test";
   // @Test, @TestFactory, @TestTemplate, @RepeatedTest and @ParameterizedTest are all meta-annotated with @Testable
   private static final String JUPITER_TEST = "org.junit.platform.commons.annotation.Testable";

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
      if (hasAnnotation(type, TESTNG_TEST)) {
         found[0] = true;
      }
      for (Method method : type.getDeclaredMethods()) {
         if (hasAnnotation(method, TESTNG_TEST)) {
            found[0] = true;
         }
         if (hasAnnotation(method, JUPITER_TEST)) {
            found[1] = true;
         }
      }
   }

   private static boolean hasAnnotation(AnnotatedElement element, String annotationName) {
      try {
         return hasAnnotation(element, annotationName, new HashSet<>());
      } catch (LinkageError | RuntimeException e) {
         // An annotation type is not available on this module's test classpath, so it cannot be present
         return false;
      }
   }

   private static boolean hasAnnotation(AnnotatedElement element, String annotationName,
         Set<Class<? extends Annotation>> visited) {
      for (Annotation annotation : element.getAnnotations()) {
         Class<? extends Annotation> annotationType = annotation.annotationType();
         if (annotationType.getName().equals(annotationName)) {
            return true;
         }
         if (visited.add(annotationType) && hasAnnotation(annotationType, annotationName, visited)) {
            return true;
         }
      }
      return false;
   }
}
