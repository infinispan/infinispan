package org.infinispan.cli.commands;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

import org.infinispan.cli.Context;
import org.infinispan.cli.impl.ContextImpl;
import org.infinispan.cli.test.AeshTestShell;
import org.infinispan.cli.test.CliExtension;
import org.infinispan.cli.test.CliTerminal;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

@Cli
public class CLITest {

   private static final String UNREACHABLE_URL = "http://127.0.0.1:1";

   @RegisterExtension
   final CliExtension cli = new CliExtension();

   @Test
   public void testInternalBookmarkIsPassedToConnectorUnchanged(@TempDir Path configPath) {
      RecordingContext context = new RecordingContext(configPath);
      CLI cli = new CLI();
      cli.setContext(context);
      cli.connect = Bookmark.INTERNAL_BOOKMARK;

      cli.afterParse();

      assertEquals(Bookmark.INTERNAL_BOOKMARK, context.connectionString);
   }

   @Test
   public void testVersionTakesPrecedenceOverConnectionOptions() {
      try (CliTerminal terminal = cli.run("-v", "-t", "/nonexistent/truststore")) {
         assertEquals(0, terminal.exitCode(), terminal.output());
         terminal.assertContains("CLI");
      }
   }

   @Test
   public void testBatchIsNotRunWhenConnectionFails() throws Exception {
      Path batch = cli.configPath().resolve("batch.cli");
      Files.writeString(batch, "echo hello\n");

      try (CliTerminal terminal = cli.run("-c", UNREACHABLE_URL, "-f", batch.toString())) {
         assertEquals(1, terminal.exitCode(), terminal.output());
         terminal.assertContains("Error connecting to " + UNREACHABLE_URL);
         terminal.assertNotContains("hello");
      }
   }

   @Test
   public void testBatchIsRunWhenConnectionFailureIsIgnored() throws Exception {
      Path batch = cli.configPath().resolve("batch.cli");
      Files.writeString(batch, "echo hello\n");

      try (CliTerminal terminal = cli.run("--on-error=IGNORE", "-c", UNREACHABLE_URL, "-f", batch.toString())) {
         terminal.assertContains("Error connecting to " + UNREACHABLE_URL);
         terminal.assertContains("hello");
      }
   }

   @Test
   public void testConnectCommandReportsConnectionFailure() {
      try (CliTerminal terminal = cli.batch("connect " + UNREACHABLE_URL)) {
         terminal.assertContains("Error connecting to " + UNREACHABLE_URL);
         terminal.assertNotContains("ClosedChannelException");
      }
   }

   @Test
   public void testSystemPropertiesAreApplied(@TempDir Path configPath) {
      RecordingContext context = new RecordingContext(configPath);
      CLI command = new CLI();
      command.setContext(context);
      command.propertyMap = Map.of("fromSystem", "value");

      command.afterParse();

      assertEquals("value", context.getProperty("fromSystem"));
   }

   @Test
   public void testPropertiesFileIsApplied(@TempDir Path configPath) throws Exception {
      Path propertiesFile = configPath.resolve("extra.properties");
      Files.writeString(propertiesFile, "fromFile=value\n");
      RecordingContext context = new RecordingContext(configPath);
      CLI command = new CLI();
      command.setContext(context);
      command.properties = propertiesFile.toString();
      command.propertyMap = Map.of("fromFile", "system");

      command.afterParse();

      // System properties take precedence over the properties file
      assertEquals("system", context.getProperty("fromFile"));
   }

   @Test
   public void testExistingPropertiesAreNotOverridden(@TempDir Path configPath) {
      RecordingContext context = new RecordingContext(configPath);
      context.setProperty("key", "existing");
      CLI command = new CLI();
      command.setContext(context);
      command.propertyMap = Map.of("key", "new");

      command.afterParse();

      assertEquals("existing", context.getProperty("key"));
   }

   @Test
   public void testConfigurationFileIsLoadedOnStartup(@TempDir Path configPath) throws Exception {
      Files.writeString(configPath.resolve("cli.properties"), "fromConfig=value\n");

      RecordingContext context = new RecordingContext(configPath);

      assertEquals("value", context.getProperty("fromConfig"));
   }

   @Test
   public void testInvalidPropertiesFileIsReported(@TempDir Path configPath) {
      RecordingContext context = new RecordingContext(configPath);
      CLI command = new CLI();
      command.setContext(context);
      command.properties = configPath.resolve("missing.properties").toString();

      assertThrows(IllegalArgumentException.class, command::afterParse);
   }

   @Test
   public void testAutoconnectPropertySetsAPendingConnection(@TempDir Path configPath) {
      RecordingContext context = new RecordingContext(configPath);
      context.setProperty(Context.Property.AUTOCONNECT_URL.propertyName(), "http://localhost:11222");
      CLI command = new CLI();
      command.setContext(context);

      command.afterParse();

      assertEquals("http://localhost:11222", context.connectionString);
      assertNull(context.username);
   }

   @Test
   public void testUnknownBookmarkIsReported(@TempDir Path configPath) {
      RecordingContext context = new RecordingContext(configPath);
      CLI command = new CLI();
      command.setContext(context);
      command.connect = "missing";

      RuntimeException e = assertThrows(RuntimeException.class, command::afterParse);
      assertTrue(e.getMessage().contains("Bookmark 'missing' not found"));
   }

   @Test
   public void testInvalidOnErrorIsRejected() {
      CLI command = new CLI();
      command.onError = "BOGUS";

      assertThrows(IllegalArgumentException.class, () -> command.exec(cli.invocation()));
   }

   @Test
   public void testInvalidTruststoreIsReportedWithoutStackTrace() throws Exception {
      Path batch = cli.configPath().resolve("batch.cli");
      Files.writeString(batch, "echo hello\n");
      ByteArrayOutputStream error = new ByteArrayOutputStream();
      PrintStream originalError = System.err;
      System.setErr(new PrintStream(error, true, StandardCharsets.UTF_8));
      int exitCode;
      try {
         exitCode = CLI.main(new AeshTestShell(), cli.cliProperties(), "-t", "/nonexistent/truststore", "-f", batch.toString());
      } finally {
         System.setErr(originalError);
      }

      assertEquals(1, exitCode);
      String message = error.toString(StandardCharsets.UTF_8);
      assertTrue(message.contains("Error while configuring SSL"), message);
      assertFalse(message.contains("\tat "), message);
   }

   private static class RecordingContext extends ContextImpl {
      private String connectionString;
      private String username;
      private String password;

      RecordingContext(Path configPath) {
         super(propertiesFor(configPath));
      }

      @Override
      public void setConnection(String connectionString) {
         this.connectionString = connectionString;
      }

      @Override
      public void setConnection(String connectionString, String username, String password) {
         this.connectionString = connectionString;
         this.username = username;
         this.password = password;
      }

      private static Properties propertiesFor(Path configPath) {
         Properties properties = new Properties();
         properties.setProperty("cli.dir", configPath.toString());
         return properties;
      }
   }
}
