package org.infinispan.cli.impl;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;

import org.aesh.command.Command;
import org.aesh.command.CommandDefinition;
import org.aesh.command.CommandResult;
import org.aesh.command.impl.registry.AeshCommandRegistryBuilder;
import org.aesh.command.invocation.CommandInvocation;
import org.aesh.command.registry.CommandRegistry;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@Cli
public class CliAliasManagerTest {

   @Test
   public void testAliasesCannotShadowCommands(@TempDir Path configPath) throws Exception {
      AeshCommandRegistryBuilder<CommandInvocation> builder = AeshCommandRegistryBuilder.builder();
      builder.command(ExistingCommand.class);
      CommandRegistry<CommandInvocation> registry = builder.create();
      CliAliasManager aliasManager = new CliAliasManager(configPath.resolve("aliases").toFile(), false, registry);

      assertFalse(aliasManager.verifyNoNewAliasConflict("existing"));
      assertTrue(aliasManager.verifyNoNewAliasConflict("newAlias"));
   }

   @Test
   public void testAliasManagerWithoutRegistryAcceptsAliases(@TempDir Path configPath) throws Exception {
      CliAliasManager aliasManager = new CliAliasManager(configPath.resolve("aliases").toFile(), false, null);

      assertTrue(aliasManager.verifyNoNewAliasConflict("anything"));
   }

   @CommandDefinition(name = "existing", description = "An existing command")
   public static class ExistingCommand implements Command<CommandInvocation> {
      @Override
      public CommandResult execute(CommandInvocation invocation) {
         return CommandResult.SUCCESS;
      }
   }
}
