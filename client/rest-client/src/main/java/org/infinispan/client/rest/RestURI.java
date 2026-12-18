package org.infinispan.client.rest;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import org.infinispan.client.rest.configuration.RestClientConfigurationBuilder;
import org.infinispan.client.rest.configuration.RestClientConfigurationProperties;
import org.infinispan.commons.util.Sensitive;
import org.infinispan.commons.util.UriUtils;

/**
 * @author Tristan Tarrant &lt;tristan@infinispan.org&gt;
 * @since 12.0
 **/
public class RestURI {

   public static final String[] EMPTY_STRING_ARRAY = new String[0];

   public static RestURI create(String uriString) {
      try {
         return create(new URI(uriString));
      } catch (URISyntaxException e) {
         // The URI may carry credentials in its userinfo, so neither the original string nor the URISyntaxException
         // (whose message and stack trace contain it) must be propagated: only the sanitized reason is reported
         throw new IllegalArgumentException("Invalid URI: " + e.getReason());
      }
   }

   public static RestURI create(URI uri) {
      if (!"http".equals(uri.getScheme()) && !"https".equals(uri.getScheme())) {
         throw new IllegalArgumentException("Unsupported URI scheme: " + uri.getScheme());
      }
      final List<InetSocketAddress> addresses;
      final String[] userInfo;
      if (uri.getHost() != null) {
         addresses = Collections.singletonList(InetSocketAddress.createUnresolved(uri.getHost(), uri.getPort() < 0 ? RestClientConfigurationProperties.DEFAULT_REST_PORT : uri.getPort()));
         // Split the raw userinfo before decoding so that encoded ':' or '@' in the credentials cannot alter the split
         userInfo = uri.getRawUserInfo() != null ? UriUtils.decode(uri.getRawUserInfo().split(":", 2)) : EMPTY_STRING_ARRAY;
      } else {
         // We need to handle this by hand. Operate on the raw authority so that encoded '@', ':' or ',' in the
         // credentials cannot alter the split
         String authority = uri.getRawAuthority();
         final int at = authority.lastIndexOf('@');
         userInfo = at < 0 ? EMPTY_STRING_ARRAY : UriUtils.decode(authority.substring(0, at).split(":", 2));
         String[] hosts = at < 0 ? authority.split(",") : authority.substring(at + 1).split(",");
         addresses = new ArrayList<>(hosts.length);
         for (String rawHost : hosts) {
            String host = UriUtils.decode(rawHost);
            int colon = host.lastIndexOf(':');
            int port = RestClientConfigurationProperties.DEFAULT_REST_PORT;
            if (colon >= 0) {
               try {
                  port = Integer.parseInt(host.substring(colon + 1));
               } catch (NumberFormatException e) {
                  // The token may contain sensitive information: do not include it in the exception message
                  throw new IllegalArgumentException("Invalid port in URI");
               }
            }
            addresses.add(InetSocketAddress.createUnresolved(colon < 0 ? host : host.substring(0, colon), port));
         }
      }
      Properties properties = new Properties();
      if (uri.getRawQuery() != null) {
         // Split the raw query before decoding so that encoded '&' or '=' in a value cannot alter the split
         String[] parts = uri.getRawQuery().split("&");
         for (String part : parts) {
            int eq = part.indexOf('=');
            if (eq < 0) {
               throw new IllegalArgumentException("Malformed query parameter in URI");
            } else {
               properties.setProperty(RestClientConfigurationProperties.ICR + UriUtils.decode(part.substring(0, eq)), UriUtils.decode(part.substring(eq + 1)));
            }
         }
      }
      return new RestURI(addresses, "https".equals(uri.getScheme()), userInfo.length > 0 ? userInfo[0] : null, userInfo.length > 1 ? userInfo[1] : null, properties);

   }

   private final List<InetSocketAddress> addresses;
   private final boolean ssl;
   private final String username;
   private final String password;
   private final Properties properties;


   private RestURI(List<InetSocketAddress> addresses, boolean ssl, String username, String password, Properties properties) {
      this.addresses = addresses;
      this.ssl = ssl;
      this.username = username;
      this.password = password;
      this.properties = properties;
   }

   public List<InetSocketAddress> getAddresses() {
      return addresses;
   }

   public boolean isSsl() {
      return ssl;
   }

   public String getUsername() {
      return username;
   }

   public String getPassword() {
      return password;
   }

   public Properties getProperties() {
      return properties;
   }

   public RestClientConfigurationBuilder toConfigurationBuilder() {
      RestClientConfigurationBuilder builder = new RestClientConfigurationBuilder();
      for (InetSocketAddress address : addresses) {
         builder.addServer().host(address.getHostString()).port(address.getPort());
      }
      if (ssl) {
         builder.security().ssl().enable();
      }
      if (username != null) {
         builder.security().authentication().username(username);
      }
      if (password != null) {
         builder.security().authentication().password(password);
      }
      builder.withProperties(properties);
      return builder;
   }

   @Override
   public String toString() {
      return "RestURI{" +
            "addresses=" + addresses +
            ", ssl=" + ssl +
            ", username='" + redact(username) + '\'' +
            ", password='" + redact(password) + '\'' +
            ", properties=" + Sensitive.redacted(properties) +
            '}';
   }

   private static String redact(String value) {
      return value == null ? "null" : "***";
   }
}
