package org.infinispan.cli.commands;

import static org.infinispan.commons.util.Util.EMPTY_STRING_ARRAY;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.Provider;
import java.security.UnrecoverableKeyException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.logging.Filter;
import java.util.logging.Logger;

import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;

import org.aesh.command.AeshCommandRuntimeBuilder;
import org.aesh.command.Command;
import org.aesh.command.CommandDefinition;
import org.aesh.command.CommandResult;
import org.aesh.command.CommandRuntime;
import org.aesh.command.impl.completer.CommandSuggestionProvider;
import org.aesh.command.impl.completer.FileOptionCompleter;
import org.aesh.command.impl.registry.AeshCommandRegistryBuilder;
import org.aesh.command.invocation.CommandInvocation;
import org.aesh.command.option.Option;
import org.aesh.command.option.OptionGroup;
import org.aesh.command.option.OptionList;
import org.aesh.command.registry.CommandRegistry;
import org.aesh.command.registry.CommandRegistryException;
import org.aesh.command.settings.SettingsBuilder;
import org.aesh.command.shell.Shell;
import org.aesh.complete.AeshCompleteOperation;
import org.aesh.console.ReadlineConsole;
import org.aesh.io.Resource;
import org.aesh.readline.suggestion.CompositeSuggestionProvider;
import org.infinispan.cli.Context;
import org.infinispan.cli.activators.ContextAwareCommandActivatorProvider;
import org.infinispan.cli.commands.kubernetes.Kube;
import org.infinispan.cli.commands.rest.Add;
import org.infinispan.cli.commands.rest.Alter;
import org.infinispan.cli.commands.rest.Availability;
import org.infinispan.cli.commands.rest.Backup;
import org.infinispan.cli.commands.rest.Cas;
import org.infinispan.cli.commands.rest.ClearCache;
import org.infinispan.cli.commands.rest.Cluster;
import org.infinispan.cli.commands.rest.Create;
import org.infinispan.cli.commands.rest.Drop;
import org.infinispan.cli.commands.rest.Get;
import org.infinispan.cli.commands.rest.Health;
import org.infinispan.cli.commands.rest.Index;
import org.infinispan.cli.commands.rest.Logging;
import org.infinispan.cli.commands.rest.Migrate;
import org.infinispan.cli.commands.rest.Put;
import org.infinispan.cli.commands.rest.Query;
import org.infinispan.cli.commands.rest.Raft;
import org.infinispan.cli.commands.rest.Rebalance;
import org.infinispan.cli.commands.rest.Remove;
import org.infinispan.cli.commands.rest.Reset;
import org.infinispan.cli.commands.rest.Schema;
import org.infinispan.cli.commands.rest.Server;
import org.infinispan.cli.commands.rest.Shutdown;
import org.infinispan.cli.commands.rest.Site;
import org.infinispan.cli.commands.rest.Task;
import org.infinispan.cli.commands.rest.Topology;
import org.infinispan.cli.commands.troubleshoot.Troubleshoot;
import org.infinispan.cli.completers.ContextAwareCompleterInvocationProvider;
import org.infinispan.cli.completers.HistorySuggestionProvider;
import org.infinispan.cli.completers.OnErrorCompleter;
import org.infinispan.cli.connection.RegexHostnameVerifier;
import org.infinispan.cli.impl.AeshDelegatingShell;
import org.infinispan.cli.impl.CliAliasManager;
import org.infinispan.cli.impl.CliCommandNotFoundHandler;
import org.infinispan.cli.impl.CliRuntimeRunner;
import org.infinispan.cli.impl.CliShell;
import org.infinispan.cli.impl.ContextAwareCommandInvocation;
import org.infinispan.cli.impl.ContextAwareCommandInvocationProvider;
import org.infinispan.cli.impl.ContextAwareQuitHandler;
import org.infinispan.cli.impl.ContextImpl;
import org.infinispan.cli.impl.ExitCodeResultHandler;
import org.infinispan.cli.impl.KubernetesContext;
import org.infinispan.cli.impl.SSLContextSettings;
import org.infinispan.cli.impl.StreamShell;
import org.infinispan.cli.logging.Messages;
import org.infinispan.cli.util.ZeroSecurityHostnameVerifier;
import org.infinispan.cli.util.ZeroSecurityTrustManager;
import org.infinispan.commons.jdkspecific.ProcessInfo;
import org.infinispan.commons.util.SecurityProviders;
import org.infinispan.commons.util.ServiceFinder;
import org.infinispan.commons.util.Util;
import org.infinispan.security.actions.SecurityActions;
import org.wildfly.security.credential.store.WildFlyElytronCredentialStoreProvider;
import org.wildfly.security.keystore.KeyStoreUtil;

/**
 * @author Tristan Tarrant &lt;tristan@infinispan.org&gt;
 * @since 11.0
 **/
@CommandDefinition(
      name = "cli",
      description = "",
      groupCommands = {
            Add.class,
            Alter.class,
            Availability.class,
            Backup.class,
            Benchmark.class,
            Bookmark.class,
            Cache.class,
            Cas.class,
            Cd.class,
            Clear.class,
            ClearCache.class,
            Cluster.class,
            Completion.class,
            Config.class,
            Connect.class,
            Container.class,
            Counter.class,
            Create.class,
            Credentials.class,
            Describe.class,
            Disconnect.class,
            Drop.class,
            Echo.class,
            Encoding.class,
            Get.class,
            Health.class,
            Index.class,
            Install.class,
            Bind.class,
            Lcd.class,
            Lls.class,
            Logging.class,
            Lpwd.class,
            Ls.class,
            Mcp.class,
            Migrate.class,
            Patch.class,
            Put.class,
            Query.class,
            Raft.class,
            Rebalance.class,
            Remove.class,
            Reset.class,
            Run.class,
            Schema.class,
            Server.class,
            Shutdown.class,
            Site.class,
            Task.class,
            Topology.class,
            Troubleshoot.class,
            User.class,
            Version.class
      }, resultHandler = ExitCodeResultHandler.class)
public class CLI extends CliCommand {

   private static final String STDIN_LEASE_OUT_OF_ORDER_WARNING = "StdinLease closed out of order";
   private static final Filter STDIN_LEASE_WARNING_FILTER = record -> {
      String message = record.getMessage();
      return message == null || !message.startsWith(STDIN_LEASE_OUT_OF_ORDER_WARNING);
   };
   // JUL's LogManager only weakly references loggers, so hold on to this one to make sure the filter survives
   // until aesh initializes its own logger.
   private static final Logger STDIN_LEASE_LOGGER = Logger.getLogger("org.aesh.terminal.StdinLeaseImpl");

   @Option(completer = FileOptionCompleter.class, shortName = 't', name = "truststore", description = "A truststore to use when connecting to SSL/TLS-enabled servers")
   String truststore;

   @Option(shortName = 's', name = "truststore-password", description = "The password for the truststore")
   String truststorePassword;

   @Option(completer = FileOptionCompleter.class, shortName = 'k', name = "keystore", description = "A keystore containing a client certificate to authenticate with the server")
   String keystore;

   @Option(shortName = 'w', name = "keystore-password", description = "The password for the keystore")
   String keystorePassword;

   @Option(name = "provider", description = "The security provider used to create the SSL/TLS context")
   String provider;

   @Option(shortName = 'v', hasValue = false, description = "Shows version information")
   boolean version;

   @Option(hasValue = false, description = "Whether to trust all server certificates", name = "trustall")
   boolean trustAll;

   @OptionList(completer = FileOptionCompleter.class, shortName = 'f', description = "File for batch mode (can be specified more than once)")
   List<String> file;

   @Option(shortName = 'c', description = "A connection URL or a bookmark name. Use '-' to connect to http://localhost:11222")
   String connect;

   @Option(shortName = 'P', description = "Sets system properties from the specified file.")
   String properties;

   @OptionGroup(shortName = 'D', description = "Sets a system property")
   Map<String, String> propertyMap;

   @Option(name = "hostname-verifier", description = "A regular expression used to match hostnames when connecting to SSL/TLS-enabled servers")
   String hostnameVerifier;

   @Option(name = "on-error", description = "Action to take when a command fails", completer = OnErrorCompleter.class, defaultValue = "FAIL_FAST")
   String onError;

   @Option(description = "Whether to echo commands to the output", hasValue = false)
   boolean echo;

   private OnErrorCompleter.OnError oe;

   @Override
   public void afterParse() {
      if (help || version) {
         return;
      }
      if (propertyMap != null) {
         propertyMap.forEach(context.properties()::putIfAbsent);
      }
      if (properties != null) {
         try (Reader r = Files.newBufferedReader(Paths.get(properties))) {
            Properties loaded = new Properties();
            loaded.load(r);
            loaded.forEach(context.properties()::putIfAbsent);
         } catch (IOException e) {
            throw new IllegalArgumentException(e);
         }
      }
      try {
         configureSslContext(context, truststore, truststorePassword, keystore, keystorePassword, provider, hostnameVerifier, trustAll);
      } catch (Exception e) {
         throw new RuntimeException(Messages.MSG.keyStoreError(e.getMessage()));
      }
      String connectionString = connect != null ? connect : context.getProperty(Context.Property.AUTOCONNECT_URL);

      if (connectionString != null) {
         // If it doesn't look like a URL, try to resolve it as a bookmark. The internal bookmark is a
         // shorthand for the local connection string, so it must be passed through to the connector unchanged.
         if (!connectionString.contains("://") && !Bookmark.INTERNAL_BOOKMARK.equals(connectionString)) {
            Bookmark.ResolvedBookmark bookmark = Bookmark.resolve(context, connectionString);
            if (bookmark != null) {
               // Reconfigure SSL if the bookmark has SSL settings
               String bmTruststore = bookmark.truststore();
               String bmKeystore = bookmark.keystore();
               if (bmTruststore != null || bmKeystore != null || bookmark.trustAll()) {
                  try {
                     configureSslContext(context, bmTruststore, bookmark.truststorePassword(), bmKeystore, bookmark.keystorePassword(), provider, bookmark.hostnameVerifier(), bookmark.trustAll());
                  } catch (Exception e) {
                     throw new RuntimeException(Messages.MSG.keyStoreError(e.getMessage()));
                  }
               }
               context.setConnection(bookmark.url(), bookmark.username(), bookmark.password());
               connectionString = null; // bookmark resolved
            } else {
               throw new RuntimeException(Messages.MSG.bookmarkNotFound(connectionString));
            }
         }
         if (connectionString != null) {
            context.setConnection(connectionString);
         }
      }
   }

   @Override
   public CommandResult exec(ContextAwareCommandInvocation invocation) {
      if (help) {
         invocation.println(invocation.getHelpInfo());
         return CommandResult.SUCCESS;
      }
      if (version) {
         invocation.printf("%s CLI %s\n", org.infinispan.commons.util.Version.getBrandName(), org.infinispan.commons.util.Version.getBrandVersion());
         invocation.printf("License Apache License, v. 2.0. https://www.apache.org/licenses/LICENSE-2.0\n");
         return CommandResult.SUCCESS;
      }
      context = invocation.getContext();
      oe = onError != null ? OnErrorCompleter.OnError.valueOf(onError) : OnErrorCompleter.OnError.FAIL_FAST;
      boolean failAtEnd = false;
      boolean connectionConfigured = context.hasConnection();
      boolean connected = true;
      try {
         context.connection(); // connects in case of a pending connection
         connected = context.isConnected();
      } catch (Exception e) {
         // if an error occurs, leave in disconnected state
         context.disconnect();
         invocation.errorln(e.getMessage());
         connected = false;
      }
      if (connectionConfigured && !connected) {
         // The failure has already been reported while establishing the connection
         if (oe == OnErrorCompleter.OnError.FAIL_FAST) {
            return CommandResult.FAILURE;
         } else if (oe == OnErrorCompleter.OnError.FAIL_AT_END) {
            failAtEnd = true;
         }
      }
      if (file != null) {
         return batch(file, invocation.getShell(), failAtEnd);
      } else {
         if (context.getProperty(Context.Property.AUTOEXEC) != null) {
            batch(List.of(context.getProperty(Context.Property.AUTOEXEC)), invocation.getShell(), failAtEnd);
         }
         return interactive(invocation.getShell());
      }
   }

   public static void configureSslContext(Context context, String truststore, String truststorePassword, String keystore, String keystorePassword, String providerName, String hostnameVerifier, boolean trustAll) throws UnrecoverableKeyException, KeyStoreException, NoSuchAlgorithmException, IOException {
      Provider[] providers = SecurityProviders.discoverSecurityProviders(CLI.class.getClassLoader());
      providerName = providerName != null ? providerName : context.getProperty(Context.Property.PROVIDER);
      String sslKeyStore = keystore != null ? keystore : context.getProperty(Context.Property.KEYSTORE);
      KeyManager[] keyManagers = null;
      if (sslKeyStore != null) {
         String sslKeyStorePassword = keystorePassword != null ? keystorePassword : context.getProperty(Context.Property.KEYSTORE_PASSWORD);
         try (FileInputStream f = new FileInputStream(sslKeyStore)) {
            KeyStore ks = KeyStoreUtil.loadKeyStore(() -> providers, providerName, f, sslKeyStore, sslKeyStorePassword != null ? sslKeyStorePassword.toCharArray() : null);
            KeyManagerFactory keyManagerFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            keyManagerFactory.init(ks, sslKeyStorePassword != null ? sslKeyStorePassword.toCharArray() : null);
            keyManagers = keyManagerFactory.getKeyManagers();
         }
      }
      String sslTrustStore = truststore != null ? truststore : context.getProperty(Context.Property.TRUSTSTORE);

      if (sslTrustStore != null) {
         TrustManagerFactory trustManagerFactory;
         String sslTrustStorePassword = truststorePassword != null ? truststorePassword : context.getProperty(Context.Property.TRUSTSTORE_PASSWORD);
         try (FileInputStream f = new FileInputStream(sslTrustStore)) {
            KeyStore ts = KeyStoreUtil.loadKeyStore(() -> providers, providerName, f, sslTrustStore, sslTrustStorePassword != null ? sslTrustStorePassword.toCharArray() : null);
            trustManagerFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trustManagerFactory.init(ts);
         }
         HostnameVerifier verifier = hostnameVerifier != null ? new RegexHostnameVerifier(hostnameVerifier) : null;
         SSLContextSettings sslContext = SSLContextSettings.getInstance("TLS", keyManagers, trustManagerFactory.getTrustManagers(), null, verifier);
         context.setSslContext(sslContext);
      } else if (trustAll || Boolean.parseBoolean(context.getProperty(Context.Property.TRUSTALL))) {
         SSLContextSettings sslContext = SSLContextSettings.getInstance("TLS", keyManagers, new TrustManager[]{new ZeroSecurityTrustManager()}, null, new ZeroSecurityHostnameVerifier());
         context.setSslContext(sslContext);
      }
   }

   private CommandResult batch(List<String> inputFiles, Shell shell, boolean failAtEnd) {
      CommandRegistry<CommandInvocation> commandRegistry = initializeCommands(Batch.class);

      AeshCommandRuntimeBuilder<CommandInvocation> runtimeBuilder = AeshCommandRuntimeBuilder.builder();
      runtimeBuilder
            .commandActivatorProvider(new ContextAwareCommandActivatorProvider(context))
            .commandInvocationProvider(new ContextAwareCommandInvocationProvider(context))
            .commandNotFoundHandler(new CliCommandNotFoundHandler())
            .completerInvocationProvider(new ContextAwareCompleterInvocationProvider(context))
            .aeshContext(context)
            .commandRegistry(commandRegistry);

      runtimeBuilder.shell(shell);

      CliRuntimeRunner cliRunner = new CliRuntimeRunner("batch", runtimeBuilder.build());
      List<String> args = new ArrayList<>();
      args.add("run");
      args.add("--echo=" + echo);
      args.add("--on-error=" + oe.name());
      args.addAll(inputFiles);
      int exitCode = cliRunner
            .args(args.toArray(EMPTY_STRING_ARRAY))
            .execute();
      context.disconnect();
      return failAtEnd ? CommandResult.FAILURE : CommandResult.valueOf(exitCode);
   }

   private CommandResult interactive(Shell shell) {
      // We now start an interactive CLI
      CommandRegistry<CommandInvocation> commandRegistry = initializeCommands();
      context.setRegistry(commandRegistry);
      CliAliasManager aliasManager;
      try {
         aliasManager = new CliAliasManager(context.configPath().resolve("aliases").toFile(), true, commandRegistry);
      } catch (IOException e) {
         throw new RuntimeException(e);
      }
      SettingsBuilder<CommandInvocation> settings = SettingsBuilder.builder();
      settings
            .enableAlias(true)
            .enableShellEscape(true)
            .aliasManager(aliasManager)
            .historyFile(context.configPath().resolve("history").toFile())
            .outputStream(System.out)
            .outputStreamError(System.err)
            .inputStream(System.in)
            .commandActivatorProvider(new ContextAwareCommandActivatorProvider(context))
            .commandInvocationProvider(new ContextAwareCommandInvocationProvider(context))
            .commandNotFoundHandler(new CliCommandNotFoundHandler())
            .completerInvocationProvider(new ContextAwareCompleterInvocationProvider(context))
            .commandRegistry(commandRegistry)
            .aeshContext(context)
            .quitHandler(new ContextAwareQuitHandler(context));
      if (Files.exists(context.configPath().resolve("inputrc"))) {
         settings.inputrc(context.configPath().resolve("inputrc").toFile());
      }

      if (shell instanceof AeshDelegatingShell) {
         settings.connection(((AeshDelegatingShell) shell).getConnection());
      }

      ReadlineConsole console = new ReadlineConsole(settings.build());
      if (Boolean.parseBoolean(context.getProperty(Context.Property.AUTOSUGGEST, "true"))) {
         console.setSuggestionProvider(new CompositeSuggestionProvider(
               new HistorySuggestionProvider(console::getHistory),
               new CommandSuggestionProvider<>(console.getCommandRegistry())
         ));
      }
      context.setConsole(console);
      try {
         console.start();
         return CommandResult.SUCCESS;
      } catch (IOException e) {
         throw new RuntimeException(e);
      }
   }

   private CommandRegistry<CommandInvocation> initializeCommands(Class<? extends Command<CommandInvocation>>... commands) {
      try {
         AeshCommandRegistryBuilder<CommandInvocation> registryBuilder = AeshCommandRegistryBuilder.builder();
         for (Class<? extends Command<CommandInvocation>> command : commands) {
            registryBuilder.command(command);
         }
         for (Command<?> command : ServiceFinder.load(Command.class, this.getClass().getClassLoader())) {
            registryBuilder.command(command);
         }
         return registryBuilder.create();
      } catch (CommandRegistryException e) {
         throw new RuntimeException(e);
      }
   }

   private static AeshCommandRuntimeBuilder<CommandInvocation> initialCommandRuntimeBuilder(Shell shell, Properties properties, boolean kube) throws CommandRegistryException {
      AeshCommandRegistryBuilder<CommandInvocation> registryBuilder = AeshCommandRegistryBuilder.builder();
      Context context;
      if (kube) {
         context = new KubernetesContext(properties);
         registryBuilder.command(Kube.class);
      } else {
         context = new ContextImpl(properties, shell);
         registryBuilder.command(CLI.class);
      }
      AeshCommandRuntimeBuilder<CommandInvocation> runtimeBuilder = AeshCommandRuntimeBuilder.builder();
      runtimeBuilder
            .commandActivatorProvider(new ContextAwareCommandActivatorProvider(context))
            .commandInvocationProvider(new ContextAwareCommandInvocationProvider(context))
            .commandNotFoundHandler(new CliCommandNotFoundHandler())
            .completerInvocationProvider(new ContextAwareCompleterInvocationProvider(context))
            .shell(shell)
            .aeshContext(context)
            .commandRegistry(registryBuilder.create());
      return runtimeBuilder;
   }

   static boolean isKubernetesMode() {
      return Boolean.getBoolean("infinispan.cli.kubernetes") || isPluginExecutable(ProcessInfo.getInstance().getName());
   }

   /**
    * Both <code>kubectl</code> and <code>oc</code> run a plugin by executing a binary named
    * <code>&lt;command&gt;-&lt;plugin&gt;</code>, so the CLI only knows that it is running as a plugin from the name it
    * was invoked under.
    *
    * @param command the command of the current process, i.e. the path of its executable.
    */
   static boolean isPluginExecutable(String command) {
      // The command is an absolute path on every platform the native CLI is built for
      int separator = Math.max(command.lastIndexOf('/'), command.lastIndexOf('\\'));
      String executable = command.substring(separator + 1);
      return executable.startsWith("kubectl-") || executable.startsWith("oc-");
   }

   /**
    * aesh's {@code ShellImpl.read()} and {@code PagingSupport.readKey()} lease the currently installed stdin handler
    * before replacing it with their key handler. The lease consequently always closes "out of order" even though the
    * previous handler is correctly restored, producing one spurious warning per key press (for example when scrolling
    * through {@code help}). Suppress just that message until the aesh implementation is fixed.
    */
   private static void suppressAeshStdinLeaseWarning() {
      if (STDIN_LEASE_LOGGER.getFilter() != STDIN_LEASE_WARNING_FILTER) {
         STDIN_LEASE_LOGGER.setFilter(STDIN_LEASE_WARNING_FILTER);
      }
   }

   public static int main(Shell shell, String[] args, Properties properties, boolean kube) {
      suppressAeshStdinLeaseWarning();
      ExitCodeResultHandler.reset();
      CommandRuntime<?> runtime = null;
      try {
         SecurityActions.addSecurityProvider(WildFlyElytronCredentialStoreProvider.getInstance());
         runtime = initialCommandRuntimeBuilder(shell, properties, kube).build();
         return new CliRuntimeRunner(kube ? "kube" : "cli", runtime).args(args).execute();
      } catch (Exception e) {
         System.err.println(Util.getRootCauseWithMessage(e).getMessage());
         return 1;
      } finally {
         if (runtime != null) {
            Util.close((AutoCloseable) runtime.getAeshContext());
         }
      }
   }

   public static int main(Shell shell, Properties properties, String... args) {
      return main(shell, args == null ? EMPTY_STRING_ARRAY : args, properties, isKubernetesMode());
   }

   public static void main(String... args) throws IOException {
      if (handleDynamicCompletion(args)) {
         return;
      }
      System.setProperty("log4j2.disable.jmx", "true");
      System.setProperty("log4j.configurationFactory", "org.infinispan.commons.logging.log4j.XmlConfigurationFactory");
      Shell shell = null;
      for (int i = 0; i < args.length - 1; i++) {
         if (args[i].equals("-f") && args[i + 1].equals("-")) {
            shell = new StreamShell();
         }
      }
      if (shell == null) {
         for (String arg : args) {
            if ("mcp".equals(arg)) {
               // MCP needs direct access to stdin/stdout for JSON-RPC transport.
               // Avoid CliShell which wraps stdin in a TerminalConnection.
               shell = new StreamShell(InputStream.nullInputStream(), new PrintStream(System.err, true));
               break;
            }
         }
      }
      if (shell == null) {
         if (System.console() != null) {
            shell = new CliShell();
         } else {
            shell = new StreamShell();
         }
      }
      System.exit(main(shell, System.getProperties(), args));
   }

   public static Path getServerHome(Resource server) {
      if (server != null) {
         return Paths.get(server.getAbsolutePath());
      } else {
         String serverHome = System.getProperty("infinispan.server.home.path");
         if (serverHome != null) {
            return Paths.get(serverHome);
         } else {
            // Fall back to the cwd
            return Paths.get(System.getProperty("user.dir"));
         }
      }
   }

   private static boolean handleDynamicCompletion(String[] args) {
      if (args == null || args.length == 0 || !"--aesh-complete".equals(args[0])) {
         return false;
      }
      int separatorIndex = -1;
      for (int i = 1; i < args.length; i++) {
         if ("--".equals(args[i])) {
            separatorIndex = i;
            break;
         }
      }
      String[] partialArgs;
      if (separatorIndex >= 0 && separatorIndex < args.length - 1) {
         partialArgs = Arrays.copyOfRange(args, separatorIndex + 1, args.length);
      } else {
         partialArgs = EMPTY_STRING_ARRAY;
      }
      try {
         AeshCommandRuntimeBuilder<CommandInvocation> runtimeBuilder = initialCommandRuntimeBuilder(
               new StreamShell(), System.getProperties(), isKubernetesMode());
         CommandRuntime<CommandInvocation> runtime = runtimeBuilder.build();
         String partialLine = partialArgs.length > 0 ? String.join(" ", partialArgs) : "";
         String buffer = partialLine.isEmpty() ? "cli " : "cli " + partialLine;
         AeshCompleteOperation completeOperation = new AeshCompleteOperation(buffer, buffer.length());
         runtime.complete(completeOperation);
         for (org.aesh.terminal.formatting.TerminalString candidate : completeOperation.getCompletionCandidates()) {
            System.out.println(candidate.getCharacters());
         }
      } catch (Exception e) {
         System.err.println("Completion error: " + e.getMessage());
      }
      return true;
   }
}
