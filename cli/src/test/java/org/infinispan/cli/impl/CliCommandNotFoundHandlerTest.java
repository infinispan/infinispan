package org.infinispan.cli.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;

import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;

@Cli
public class CliCommandNotFoundHandlerTest {

   @Test
   public void testUnknownCommandIsReported() {
      List<String> output = new ArrayList<>();

      new CliCommandNotFoundHandler().handleCommandNotFound("bogus", output::add);

      assertEquals(List.of("Command not found"), output);
   }
}
