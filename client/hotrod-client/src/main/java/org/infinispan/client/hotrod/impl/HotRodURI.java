package org.infinispan.client.hotrod.impl;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.infinispan.client.hotrod.configuration.ConfigurationBuilder;
import org.infinispan.client.hotrod.logging.Log;
import org.infinispan.commons.util.Sensitive;
import org.infinispan.commons.util.UriUtils;

/**
 * @author Tristan Tarrant &lt;tristan@infinispan.org&gt;
 * @since 11.0
 **/
public class HotRodURI {

   public static final String[] EMPTY_STRING_ARRAY = new String[0];

   public static HotRodURI create(String uriString) {
      try {
         return create(new URI(uriString));
      } catch (URISyntaxException e) {
         // The URI may carry credentials in its userinfo or query string, so neither the original string nor the
         // URISyntaxException (whose message and stack trace contain it) must be propagated: only the sanitized
         // reason is reported
         throw Log.HOTROD.invalidHotRodURI(e.getReason());
      }
   }

   public static HotRodURI create(URI uri) {
      if (!"hotrod".equals(uri.getScheme()) && !"hotrods".equals(uri.getScheme())) {
         throw Log.HOTROD.notaHotRodURI(uri.getScheme());
      }
      final List<InetSocketAddress> addresses;
      final String[] userInfo;
      if (uri.getHost() != null) {
         addresses = Collections.singletonList(InetSocketAddress.createUnresolved(uri.getHost(), uri.getPort() < 0 ? ConfigurationProperties.DEFAULT_HOTROD_PORT : uri.getPort()));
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
            int port = ConfigurationProperties.DEFAULT_HOTROD_PORT;
            if (colon >= 0) {
               try {
                  port = Integer.parseInt(host.substring(colon + 1));
               } catch (NumberFormatException e) {
                  // The token may contain sensitive information: do not include it in the exception message
                  throw Log.HOTROD.invalidHotRodPort();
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
               throw Log.HOTROD.invalidPropertyFormat();
            } else {
               properties.setProperty(ConfigurationProperties.ICH + UriUtils.decode(part.substring(0, eq)), UriUtils.decode(part.substring(eq + 1)));
            }
         }
      }
      return new HotRodURI(addresses, "hotrods".equals(uri.getScheme()), userInfo.length > 0 ? userInfo[0] : null, userInfo.length > 1 ? userInfo[1] : null, properties);

   }

   private final List<InetSocketAddress> addresses;
   private final boolean ssl;
   private final String username;
   private final String password;
   private final Properties properties;


   private HotRodURI(List<InetSocketAddress> addresses, boolean ssl, String username, String password, Properties properties) {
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

   public ConfigurationBuilder toConfigurationBuilder() {
      return toConfigurationBuilder(new ConfigurationBuilder());
   }

   public ConfigurationBuilder toConfigurationBuilder(ConfigurationBuilder builder) {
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
      return toString(false);
   }

   public String toString(boolean withCredentials) {
      StringBuilder sb = new StringBuilder();
      if (ssl) {
         sb.append("hotrods://");
      } else {
         sb.append("hotrod://");
      }
      if (withCredentials) {
         sb.append(username);
         sb.append(':');
         sb.append(password);
         sb.append('@');
      }
      for (int i = 0; i < addresses.size(); i++) {
         if (i > 0) {
            sb.append(',');
         }
         InetSocketAddress address = addresses.get(i);
         sb.append(address.getHostString());
         if (address.getPort() != ConfigurationProperties.DEFAULT_HOTROD_PORT) {
            sb.append(':');
            sb.append(address.getPort());
         }
      }
      if (!properties.isEmpty()) {
         sb.append('?');
         boolean first = true;
         for (Map.Entry<Object, Object> property : properties.entrySet()) {
            if (!first) {
               sb.append('&');
            }
            first = false;
            String key = property.getKey().toString();
            if (key.startsWith(ConfigurationProperties.ICH)) {
               sb.append(key.substring(ConfigurationProperties.ICH.length()));
            } else {
               sb.append(key);
            }
            sb.append('=');
            if (!withCredentials && Sensitive.isSensitiveKey(key)) {
               // The properties may carry credentials (e.g. auth_username, auth_password, auth_token): redact them
               // unless rendering the clear-text form used for serialization with clearTextSecrets()
               sb.append("***");
            } else {
               sb.append(property.getValue());
            }
         }
      }
      return sb.toString();
   }
}
