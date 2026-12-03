package org.infinispan.cli.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.aesh.command.CommandResult;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

@Cli
public class ExitCodeResultHandlerTest {

   @BeforeEach
   public void reset() {
      ExitCodeResultHandler.reset();
   }

   @Test
   public void testResetClearsTheExitCode() {
      ExitCodeResultHandler.fail();

      ExitCodeResultHandler.reset();

      assertEquals(0, ExitCodeResultHandler.exitCode());
   }

   @Test
   public void testSuccessClearsTheExitCode() {
      ExitCodeResultHandler.fail();

      new ExitCodeResultHandler().onSuccess();

      assertEquals(0, ExitCodeResultHandler.exitCode());
   }

   @Test
   public void testFailuresSetTheExitCode() {
      ExitCodeResultHandler handler = new ExitCodeResultHandler();

      handler.onFailure(CommandResult.FAILURE);
      assertEquals(1, ExitCodeResultHandler.exitCode());

      ExitCodeResultHandler.reset();
      handler.onValidationFailure(CommandResult.FAILURE, null);
      assertEquals(1, ExitCodeResultHandler.exitCode());

      ExitCodeResultHandler.reset();
      handler.onExecutionFailure(CommandResult.FAILURE, null);
      assertEquals(1, ExitCodeResultHandler.exitCode());
   }
}
