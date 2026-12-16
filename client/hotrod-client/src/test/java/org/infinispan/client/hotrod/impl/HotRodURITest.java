package org.infinispan.client.hotrod.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.infinispan.client.hotrod.configuration.ConfigurationBuilder;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies that credentials supplied in the URI are never exposed by {@link HotRodURI#toString()} or by the exception
 * messages thrown while parsing a URI, while the clear-text form used for serialization still renders them.
 */
@Tag("unit")
public class HotRodURITest {

   private static final String USERNAME = "admin";
   private static final String PASSWORD = "s3cret-Passw0rd";
   private static final String URI_WITH_CREDENTIALS = "hotrod://" + USERNAME + ":" + PASSWORD + "@localhost:11222";

   @Test
   public void testToStringDoesNotExposeCredentials() {
      String s = HotRodURI.create(URI_WITH_CREDENTIALS).toString();

      assertFalse(s.contains(PASSWORD));
      assertFalse(s.contains(USERNAME));
      // Non-sensitive information is still rendered
      assertTrue(s.contains("localhost"));
   }

   @Test
   public void testToStringDoesNotExposeCredentialProperties() {
      String uri = URI_WITH_CREDENTIALS + "?auth_password=" + PASSWORD + "&auth_username=" + USERNAME + "&auth_token=t0k3n&socket_timeout=5000";
      String s = HotRodURI.create(uri).toString();

      assertFalse(s.contains(PASSWORD));
      assertFalse(s.contains(USERNAME));
      assertFalse(s.contains("t0k3n"));
      // Non-sensitive properties are still rendered
      assertTrue(s.contains("socket_timeout=5000"));
   }

   @Test
   public void testClearTextToStringStillRendersCredentials() {
      HotRodURI uri = HotRodURI.create(URI_WITH_CREDENTIALS + "?auth_password=" + PASSWORD + "&auth_username=" + USERNAME);

      assertEquals("hotrod://" + USERNAME + ":" + PASSWORD + "@localhost?auth_password=" + PASSWORD + "&auth_username=" + USERNAME,
            uri.toString(true));
   }

   @Test
   public void testUnsupportedSchemeDoesNotExposeCredentials() {
      IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
            () -> HotRodURI.create("http://" + USERNAME + ":" + PASSWORD + "@localhost:11222"));

      assertFalse(e.getMessage().contains(PASSWORD));
      assertFalse(e.getMessage().contains(USERNAME));
      assertTrue(e.getMessage().contains("http"));
   }

   @Test
   public void testMalformedUriDoesNotExposeCredentials() {
      IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
            () -> HotRodURI.create(URI_WITH_CREDENTIALS + "/path with spaces"));

      assertFalse(e.getMessage().contains(PASSWORD));
      assertFalse(e.getMessage().contains(USERNAME));
      // The original URI must not be reachable through the cause chain either
      assertNull(e.getCause());
   }

   @Test
   public void testMalformedQueryParameterDoesNotExposeUri() {
      IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
            () -> HotRodURI.create(URI_WITH_CREDENTIALS + "?notakeyvaluepair"));

      assertFalse(e.getMessage().contains(PASSWORD));
      assertFalse(e.getMessage().contains(USERNAME));
   }

   @Test
   public void testEncodedSeparatorsInAuthorityDoNotExposeCredentials() {
      // An encoded '@' in the password must not alter the authority split: the decoded password would previously
      // leak as a host in toString()
      HotRodURI uri = HotRodURI.create("hotrod://" + USERNAME + ":p%40ssw%3Ard@one,two");

      String s = uri.toString();
      // The decoded password must not leak as a host
      assertFalse(s.contains("p@ssw"));
      assertFalse(s.contains(USERNAME));
      assertEquals(USERNAME, uri.getUsername());
      assertEquals("p@ssw:rd", uri.getPassword());
      assertEquals(2, uri.getAddresses().size());
      assertEquals("one", uri.getAddresses().get(0).getHostString());
      assertEquals("two", uri.getAddresses().get(1).getHostString());
   }

   @Test
   public void testEncodedSeparatorsInQueryDoNotExposeCredentials() {
      // Encoded '&' and '=' in a password property must not alter the query split: the value was previously split
      // into bogus properties that were partially rendered in plaintext
      HotRodURI uri = HotRodURI.create(URI_WITH_CREDENTIALS + "?auth_password=p%26x%3D" + PASSWORD);

      assertEquals("p&x=" + PASSWORD, uri.getProperties().getProperty("infinispan.client.hotrod.auth_password"));
      String s = uri.toString();
      assertFalse(s.contains(PASSWORD));
      assertFalse(s.contains("x="));
   }

   @Test
   public void testConfigurationBuilderUriSanitizesExceptionMessages() {
      IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
            () -> new ConfigurationBuilder().uri("hotrod://" + USERNAME + ":" + PASSWORD + "@host/bad path"));

      assertFalse(e.getMessage().contains(PASSWORD));
      assertFalse(e.getMessage().contains(USERNAME));
      assertNull(e.getCause());
   }

   @Test
   public void testInvalidPortDoesNotExposeCredentials() {
      IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
            () -> HotRodURI.create("hotrod://" + USERNAME + ":" + PASSWORD + "@host1,host2:" + PASSWORD));

      assertFalse(e.getMessage().contains(PASSWORD));
      assertFalse(e.getMessage().contains(USERNAME));
   }

   @Test
   public void testCredentialsAreStillParsed() {
      HotRodURI uri = HotRodURI.create(URI_WITH_CREDENTIALS + "?auth_password=" + PASSWORD);

      assertEquals(USERNAME, uri.getUsername());
      assertEquals(PASSWORD, uri.getPassword());
      assertEquals(1, uri.getAddresses().size());
      assertEquals("localhost", uri.getAddresses().get(0).getHostString());
      assertEquals(11222, uri.getAddresses().get(0).getPort());
      assertEquals(PASSWORD, uri.getProperties().getProperty("infinispan.client.hotrod.auth_password"));
   }
}
