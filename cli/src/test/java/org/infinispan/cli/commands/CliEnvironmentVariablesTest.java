package org.infinispan.cli.commands;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.wildfly.security.credential.PasswordCredential;
import org.wildfly.security.credential.store.WildFlyElytronCredentialStoreProvider;
import org.wildfly.security.credential.store.impl.KeyStoreCredentialStore;
import org.wildfly.security.password.WildFlyElytronPasswordProvider;
import org.wildfly.security.password.interfaces.ClearPassword;

@Cli
public class CliEnvironmentVariablesTest {

   @BeforeAll
   public static void registerProviders() {
      java.security.Security.addProvider(WildFlyElytronCredentialStoreProvider.getInstance());
      java.security.Security.addProvider(WildFlyElytronPasswordProvider.getInstance());
   }

   @Test
   public void testUserCreateUsesEnvironmentVariables(@TempDir Path tempDir) throws Exception {
      Path usersFile = tempDir.resolve("users.properties");
      Path groupsFile = tempDir.resolve("groups.properties");

      Result result = runCli(tempDir, Map.of("ISPN_USERNAME", "envuser", "ISPN_PASSWORD", "envpass"), "",
            "user", "create", "-g", "admin",
            "--users-file", usersFile.toString(),
            "--groups-file", groupsFile.toString());

      assertEquals(0, result.exitCode, result.output);
      assertTrue(Files.readString(usersFile).contains("envuser="));
      assertTrue(Files.readString(groupsFile).contains("envuser=admin"));
   }

   @Test
   public void testBookmarkSetUsesEnvironmentVariables(@TempDir Path tempDir) throws Exception {
      // The CLI prompts to create and confirm the master password. Supply two empty lines so that
      // the bookmark credential store is created with an empty master password.
      Result result = runCli(tempDir, Map.of("ISPN_USERNAME", "envuser", "ISPN_PASSWORD", "envpass"), "\n\n",
            "bookmark", "set", "prod", "--url=http://localhost:11222");

      assertEquals(0, result.exitCode, result.output);

      Properties bookmarks = loadProperties(tempDir.resolve(Bookmark.BOOKMARKS_FILE));
      assertEquals("envuser", bookmarks.getProperty("prod.username"));

      KeyStoreCredentialStore store = Credentials.getKeyStoreCredentialStore(
            tempDir.resolve(Bookmark.CREDENTIAL_STORE_FILE), Credentials.STORE_TYPE, false, new char[0]);
      PasswordCredential credential = store.retrieve("bookmark.prod.password", PasswordCredential.class, null, null, null);
      assertNotNull(credential);
      char[] password = credential.getPassword().castAndApply(ClearPassword.class, ClearPassword::getPassword);
      assertEquals("envpass", new String(password));
   }

   @Test
   public void testBatchFileExpandsEnvironmentVariables(@TempDir Path tempDir) throws Exception {
      Result result = runCli(tempDir, Map.of("ISPN_USERNAME", "envuser"), "echo ${env.ISPN_USERNAME}\n", "-f", "-");

      assertEquals(0, result.exitCode, result.output);
      assertTrue(result.output.contains("envuser"));
   }

   private static Result runCli(Path configDir, Map<String, String> environment, String stdin, String... args) throws Exception {
      List<String> command = new ArrayList<>();
      command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
      command.add("-cp");
      command.add(System.getProperty("java.class.path"));
      command.add(CLI.class.getName());
      command.addAll(List.of(args));

      ProcessBuilder builder = new ProcessBuilder(command);
      builder.environment().putAll(environment);
      builder.environment().put("ISPN_CLI_DIR", configDir.toString());
      builder.redirectErrorStream(true);

      Process process = builder.start();
      try (var out = process.getOutputStream()) {
         out.write(stdin.getBytes(UTF_8));
      }
      if (!process.waitFor(30, TimeUnit.SECONDS)) {
         process.destroyForcibly();
         fail("CLI process timed out");
      }
      String output = new String(process.getInputStream().readAllBytes(), UTF_8);
      return new Result(process.exitValue(), output);
   }

   private static Properties loadProperties(Path path) throws IOException {
      Properties properties = new Properties();
      try (Reader reader = Files.newBufferedReader(path)) {
         properties.load(reader);
      }
      return properties;
   }

   private record Result(int exitCode, String output) {
   }
}
