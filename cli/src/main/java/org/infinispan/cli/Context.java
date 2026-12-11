package org.infinispan.cli;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import org.aesh.command.CommandException;
import org.aesh.command.CommandResult;
import org.aesh.command.invocation.CommandInvocation;
import org.aesh.command.registry.CommandRegistry;
import org.aesh.console.AeshContext;
import org.aesh.console.ReadlineConsole;
import org.infinispan.cli.connection.Connection;
import org.infinispan.cli.impl.SSLContextSettings;
import org.infinispan.cli.resources.Resource;
import org.infinispan.commons.dataconversion.MediaType;

/**
 * Context.
 *
 * @author Tristan Tarrant
 * @since 5.2
 */
public interface Context extends AeshContext {
   Path configPath();

   void setProperty(String key, String value);

   String getProperty(String key);

   default String getProperty(Property property) {
      return getProperty(property, null);
   }

   String getProperty(Property property, String defaultValue);

   Properties properties();

   void resetProperties();

   void saveProperties();

   void setSslContext(SSLContextSettings sslContext);

   void setRegistry(CommandRegistry<? extends CommandInvocation> registry);

   /**
    * Configures a connection to the specified server. The connection is not established until it is first used.
    */
   void setConnection(String connectionString);

   /**
    * Configures a connection to the specified server using the supplied credentials. The connection is not established
    * until it is first used.
    */
   void setConnection(String connectionString, String username, String password);

   /**
    * Returns the current {@link Connection}, establishing it if needed.
    */
   Connection connection();

   /**
    * Returns whether a connection has been configured, either already established or pending.
    */
   boolean hasConnection();

   /**
    * Returns whether the connection is currently established. This method never attempts to connect.
    */
   boolean isConnected();

   /**
    * Disconnects from the server
    */
   void disconnect();

   void setConsole(ReadlineConsole console);

   CommandRegistry<? extends CommandInvocation> getRegistry();

   MediaType getEncoding();

   void setEncoding(MediaType encoding);

   void refreshPrompt();

   CommandResult changeResource(Class<? extends Resource> fromResource, String resourceType, String name) throws CommandException;

   String readPassword(String prompt, String confirmPrompt) throws InterruptedException;

   enum Property {
      TRUSTALL,
      TRUSTSTORE,
      TRUSTSTORE_PASSWORD,
      KEYSTORE,
      KEYSTORE_PASSWORD,
      PROVIDER,
      AUTOCONNECT_URL,
      AUTOEXEC,
      AUTOSUGGEST;

      public static final List<String> NAMES;

      static {
         Property[] values = values();
         final List<String> names = new ArrayList<>(values.length);
         for (Property element : values) {
            names.add(element.propertyName());
         }
         NAMES = names;
      }

      public String propertyName() {
         return name().toLowerCase().replace('_', '-');
      }
   }
}
