package org.infinispan.cli.completers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.Set;

import org.infinispan.cli.Context;
import org.infinispan.cli.commands.Bookmark;
import org.infinispan.cli.impl.ContextImpl;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@Cli
public class CompleterTest {

   @Test
   public void testBookmarkCompleterListsUniqueSortedNames(@TempDir Path configPath) throws Exception {
      Properties bookmarks = new Properties();
      bookmarks.setProperty("zeta.url", "http://localhost:11222");
      bookmarks.setProperty("alpha.url", "http://localhost:11222");
      bookmarks.setProperty("alpha.username", "user");
      try (Writer w = Files.newBufferedWriter(configPath.resolve(Bookmark.BOOKMARKS_FILE))) {
         bookmarks.store(w, null);
      }

      Collection<String> items = new BookmarkCompleter().getAvailableItems(context(configPath));

      assertEquals(List.of("alpha", "zeta"), new ArrayList<>(items));
   }

   @Test
   public void testBookmarkCompleterWithoutBookmarksFile(@TempDir Path configPath) throws Exception {
      Collection<String> items = new BookmarkCompleter().getAvailableItems(context(configPath));

      assertTrue(items.isEmpty());
   }

   @Test
   public void testOnErrorCompleterListsAllValues() {
      Collection<String> items = new OnErrorCompleter().getAvailableItems((Context) null);

      assertEquals(Set.of("IGNORE", "FAIL_FAST", "FAIL_AT_END"), Set.copyOf(items));
   }

   private static ContextImpl context(Path configPath) {
      Properties properties = new Properties();
      properties.setProperty("cli.dir", configPath.toString());
      return new ContextImpl(properties);
   }
}
