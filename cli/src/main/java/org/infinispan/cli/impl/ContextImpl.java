package org.infinispan.cli.impl;

import java.io.Closeable;
import java.io.IOException;
import java.io.Reader;
import java.io.Writer;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.Properties;
import java.util.Set;

import org.aesh.command.CommandException;
import org.aesh.command.CommandResult;
import org.aesh.command.invocation.CommandInvocation;
import org.aesh.command.registry.CommandRegistry;
import org.aesh.command.shell.Shell;
import org.aesh.console.AeshContext;
import org.aesh.console.ReadlineConsole;
import org.aesh.io.FileResource;
import org.aesh.readline.prompt.Prompt;
import org.aesh.terminal.utils.ANSI;
import org.aesh.terminal.utils.Parser;
import org.infinispan.cli.Context;
import org.infinispan.cli.connection.Connection;
import org.infinispan.cli.connection.ConnectionFactory;
import org.infinispan.cli.connection.NoConnection;
import org.infinispan.cli.logging.Messages;
import org.infinispan.cli.resources.CacheKeyResource;
import org.infinispan.cli.resources.Resource;
import org.infinispan.cli.util.SystemUtils;
import org.infinispan.commons.dataconversion.MediaType;
import org.infinispan.commons.util.Util;
import org.infinispan.commons.util.Version;

/**
 * ContextImpl.
 *
 * @author Tristan Tarrant
 * @since 5.2
 */
public class ContextImpl implements Context, AeshContext, Closeable {
   private static final String CONFIG_FILE = "cli.properties";
   private final Shell shell;
   private Connection connection = NoConnection.INSTANCE;
   private final Properties properties;
   private org.aesh.io.Resource cwd;
   private ReadlineConsole console;
   private SSLContextSettings sslContext;
   private CommandRegistry<? extends CommandInvocation> registry;
   private final Path configPath;

   public ContextImpl() {
      this(System.getProperties());
   }

   public ContextImpl(Properties properties) {
      this(properties, null);
   }

   public ContextImpl(Properties defaults, Shell shell) {
      this.properties = new Properties(defaults);
      this.shell = shell;
      String userDir = properties.getProperty("user.dir");
      cwd = userDir != null ? new FileResource(userDir) : null;
      configPath = getConfigurationDirectory(properties);
      Path configFile = configPath.resolve(CONFIG_FILE);
      if (Files.exists(configFile)) {
         try (Reader r = Files.newBufferedReader(configFile)) {
            properties.load(r);
         } catch (IOException e) {
            System.err.println(Messages.MSG.configLoadFailed(configFile.toString()));
         }
      }
   }

   @Override
   public Path configPath() {
      return configPath;
   }

   @Override
   public void setProperty(String key, String value) {
      if (value == null) {
         properties.remove(key);
      } else {
         properties.setProperty(key, value);
      }
   }

   @Override
   public String getProperty(String key) {
      return properties.getProperty(key);
   }

   @Override
   public String getProperty(Property property, String defaultValue) {
      return properties.getProperty(property.propertyName(), defaultValue);
   }

   @Override
   public Properties properties() {
      return properties;
   }

   @Override
   public void resetProperties() {
      properties.clear();
   }

   @Override
   public void saveProperties() {
      Path configFile = configPath.resolve(CONFIG_FILE);
      try {
         Files.createDirectories(configPath);
         try (Writer w = Files.newBufferedWriter(configFile)) {
            properties.store(w, null);
         }
      } catch (IOException e) {
         System.err.println(Messages.MSG.configStoreFailed(configFile.toString()));
      }
   }

   @Override
   public void setSslContext(SSLContextSettings sslContext) {
      this.sslContext = sslContext;
   }

   @Override
   public void setConnection(String connectionString) {
      disconnect();
      connection = ConnectionFactory.getConnection(this, connectionString, sslContext);
   }

   @Override
   public void setConnection(String connectionString, String username, String password) {
      disconnect();
      connection = ConnectionFactory.getConnection(this, connectionString, sslContext);
      if (username != null) {
         // Apply the credentials before the connection is established lazily
         connection.credentials(username, password);
      }
   }

   @Override
   public Connection connection() {
      if (!connection.isConnected()) {
         connect();
      }
      return connection;
   }

   @Override
   public boolean hasConnection() {
      return connection != NoConnection.INSTANCE;
   }

   @Override
   public boolean isConnected() {
      return connection.isConnected();
   }

   private void connect() {
      // Attempt a connection. If we receive an exception we might need credentials
      try {
         connection.connect();
      } catch (AccessDeniedException accessDenied) {
         try {
            Util.close(connection);
            String username = connection.getUsername();
            String password = null;
            java.io.Console sysConsole = System.console();
            if (shell != null && shell.connection() != null && shell.connection().reading()) {
               if (username == null) {
                  username = shell.readLine(Messages.MSG.username());
               }
               password = username.isEmpty() ? "" : shell.readLine(new Prompt(Messages.MSG.password(), '*'));
            } else if (sysConsole != null) {
               if (username == null) {
                  username = sysConsole.readLine(Messages.MSG.username());
               }
               password = username.isEmpty() ? "" : new String(sysConsole.readPassword(Messages.MSG.password()));
            } else {
               // There is no way to ask the user for credentials, so report the original failure
               throw accessDenied;
            }
            connection.connect(username, password);
         } catch (Exception e) {
            disconnect();
            showError(shell, e);
         }
      } catch (Exception e) {
         // Connection failures are not always reported as IOExceptions, e.g. the JDK REST client fails to
         // create the client when the server is unreachable
         disconnect();
         showError(shell, e);
      }
      refreshPrompt();
   }

   private void buildPrompt(Resource resource, StringBuilder builder) {
      if (resource != null) {
         if (resource.getParent() != null) {
            buildPrompt(resource.getParent(), builder);
         }
         builder.append("/").append(resource.getName());
      }
   }

   public void refreshPrompt() {
      if (console != null) {
         if (connection.isConnected()) {
            StringBuilder prompt = new StringBuilder();
            prompt.append("[").append(ANSI.GREEN_TEXT).append(connection.getConnectionInfo()).append(ANSI.DEFAULT_TEXT);
            buildPrompt(connection.getActiveResource(), prompt);
            prompt.append("]> ");
            console.setPrompt(prompt.toString());
         } else {
            console.setPrompt("[" + ANSI.YELLOW_TEXT + "disconnected" + ANSI.DEFAULT_TEXT + "]> ");
         }
      }
   }

   @Override
   public CommandResult changeResource(Class<? extends Resource> fromResource, String resourceType, String name) throws CommandException {
      try {
         Resource resource;
         if (fromResource != null) {
            resource = connection.getActiveResource().findAncestor(fromResource).getChild(resourceType, name);
         } else {
            resource = connection.getActiveResource().getResource(name);
         }
         if (!(resource instanceof CacheKeyResource)) {
            connection.setActiveResource(resource);
         }
         refreshPrompt();
         return CommandResult.SUCCESS;
      } catch (IOException e) {
         throw new CommandException(e);
      }
   }

   @Override
   public void disconnect() {
      Util.close(connection);
      connection = NoConnection.INSTANCE;
      refreshPrompt();
   }

   @Override
   public MediaType getEncoding() {
      return connection.getEncoding();
   }

   @Override
   public void setEncoding(MediaType encoding) {
      connection.setEncoding(encoding);
   }

   @Override
   public void setConsole(ReadlineConsole console) {
      this.console = console;
      refreshPrompt();
   }

   @Override
   public CommandRegistry<? extends CommandInvocation> getRegistry() {
      return registry;
   }

   @Override
   public void setRegistry(CommandRegistry<? extends CommandInvocation> registry) {
      this.registry = registry;
   }

   @Override
   public org.aesh.io.Resource getCurrentWorkingDirectory() {
      return cwd;
   }

   @Override
   public void setCurrentWorkingDirectory(org.aesh.io.Resource cwd) {
      this.cwd = cwd;
   }

   @Override
   public Set<String> exportedVariableNames() {
      return Collections.emptySet();
   }

   @Override
   public String exportedVariable(String key) {
      return null;
   }

   @Override
   public void close() {
      disconnect();
   }

   public static Path getConfigurationDirectory(Properties properties) {
      String cliDir = properties.getProperty("cli.dir");
      if (cliDir == null) {
         cliDir = System.getenv("ISPN_CLI_DIR");
      }
      if (cliDir != null) {
         return Paths.get(cliDir);
      } else {
         return Paths.get(SystemUtils.getAppConfigFolder(Version.getBrandName().toLowerCase().replace(' ', '_')));
      }
   }

   @Override
   public String readPassword(String prompt, String confirmPrompt) throws InterruptedException {
      String password = readLine(new Prompt(prompt, '*'));
      if (password == null) {
         throw Messages.MSG.cannotReadInputNonInteractive();
      }
      if (confirmPrompt != null) {
         String confirm = null;
         while (confirm == null || !confirm.equals(password)) {
            confirm = readLine(new Prompt(confirmPrompt, '*'));
            if (confirm == null) {
               throw Messages.MSG.cannotReadInputNonInteractive();
            }
         }
      }
      return password;
   }

   private String readLine(Prompt prompt) throws InterruptedException {
      if (shell != null) {
         return shell.readLine(prompt);
      }
      // A context without a shell can still prompt when the process owns a console (e.g. Kubernetes mode)
      java.io.Console console = System.console();
      if (console == null) {
         throw Messages.MSG.cannotReadInputNonInteractive();
      }
      console.writer().print(Parser.fromCodePoints(prompt.getANSI()));
      console.writer().flush();
      if (prompt.isMasking()) {
         char[] password = console.readPassword();
         return password == null ? null : new String(password);
      }
      return console.readLine();
   }

   private void showError(Shell shell, Throwable t) {
      if (shell != null) {
         shell.writeln(t.getMessage());
      } else {
         System.err.println(t.getMessage());
      }
   }
}
