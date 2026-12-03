package org.infinispan.cli.commands;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.file.Path;
import java.util.Properties;

import org.infinispan.cli.impl.ContextImpl;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@Cli
public class CLITest {

   @Test
   public void testInternalBookmarkIsPassedToConnectorUnchanged(@TempDir Path configPath) {
      RecordingContext context = new RecordingContext(configPath);
      CLI cli = new CLI();
      cli.setContext(context);
      cli.connect = Bookmark.INTERNAL_BOOKMARK;

      cli.afterParse();

      assertEquals(Bookmark.INTERNAL_BOOKMARK, context.connectionString);
   }

   private static class RecordingContext extends ContextImpl {
      private String connectionString;

      RecordingContext(Path configPath) {
         super(propertiesFor(configPath));
      }

      @Override
      public void setConnection(String connectionString) {
         this.connectionString = connectionString;
      }

      @Override
      public void setConnection(String connectionString, String username, String password) {
         fail("The internal bookmark must not be resolved as a bookmark");
      }

      private static Properties propertiesFor(Path configPath) {
         Properties properties = new Properties();
         properties.setProperty("cli.dir", configPath.toString());
         return properties;
      }
   }
}
