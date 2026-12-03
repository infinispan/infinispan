package org.infinispan.cli.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

import org.aesh.readline.prompt.Prompt;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;
@Cli
public class StreamShellTest {

   @Test
   public void testReadLineReturnsLinesUntilTheEndOfTheStream() throws Exception {
      StreamShell shell = new ShellBuilder("first\nsecond\n").build();

      assertEquals("first", shell.readLine());
      assertEquals("second", shell.readLine());
      assertNull(shell.readLine());
   }

   @Test
   public void testReadLineWithPromptIgnoresThePrompt() throws Exception {
      StreamShell shell = new ShellBuilder("secret\n").build();

      assertEquals("secret", shell.readLine((Prompt) null));
   }

   @Test
   public void testWritesAreForwardedToTheOutput() {
      ShellBuilder builder = new ShellBuilder("");

      StreamShell shell = builder.build();
      shell.write("a", false);
      shell.writeln("b", false);
      shell.write('c');
      shell.write(new int[]{'d'});
      builder.out.flush();

      assertEquals("ab" + System.lineSeparator() + "cd", builder.output());
   }

   @Test
   public void testTerminalCapabilities() {
      StreamShell shell = new ShellBuilder("").build();

      assertFalse(shell.enableAlternateBuffer());
      assertFalse(shell.enableMainBuffer());
      assertEquals(20, shell.size().getHeight());
      assertEquals(80, shell.size().getWidth());
      shell.clear();
   }

   private static class ShellBuilder {
      private final ByteArrayOutputStream output = new ByteArrayOutputStream();
      private final PrintStream out = new PrintStream(output, true, StandardCharsets.UTF_8);
      private final String input;

      private ShellBuilder(String input) {
         this.input = input;
      }

      private StreamShell build() {
         return new StreamShell(new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)), out);
      }

      private String output() {
         return output.toString(StandardCharsets.UTF_8);
      }
   }
}
