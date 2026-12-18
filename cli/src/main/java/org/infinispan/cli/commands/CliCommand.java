package org.infinispan.cli.commands;

import org.aesh.command.Command;
import org.aesh.command.CommandException;
import org.aesh.command.CommandLifecycle;
import org.aesh.command.CommandResult;
import org.aesh.command.option.Option;
import org.aesh.console.AeshContext;
import org.infinispan.cli.Context;
import org.infinispan.cli.impl.ContextAwareCommandInvocation;
import org.infinispan.cli.impl.ExitCodeResultHandler;
import org.infinispan.commons.CacheConfigurationException;
import org.infinispan.commons.util.Util;

/**
 * @author Tristan Tarrant &lt;tristan@infinispan.org&gt;
 * @since 10.0
 **/
public abstract class CliCommand implements Command<ContextAwareCommandInvocation>, CommandLifecycle {
   @Option(shortName = 'h', hasValue = false, overrideRequired = true)
   public boolean help;

   protected Context context;

   @Override
   public void setContext(AeshContext context) {
      this.context = (Context) context;
   }

   @Override
   public CommandResult execute(ContextAwareCommandInvocation invocation) throws CommandException {
      if (help) {
         invocation.println(invocation.getHelpInfo());
         return CommandResult.SUCCESS;
      }
      try {
         CommandResult result = exec(invocation);
         if (result == CommandResult.FAILURE) {
            // Record the failure for callers that cannot observe the result,
            // e.g. commands executed from a batch file via Run
            ExitCodeResultHandler.fail();
         }
         return result;
      } catch (CommandException e) {
         ExitCodeResultHandler.fail();
         Throwable cause = Util.getRootCause(e);
         invocation.errorln(e.getLocalizedMessage());
         if (cause != e) {
            invocation.errorln(cause.getClass().getSimpleName() + ": " + cause.getLocalizedMessage());
         }
         return CommandResult.FAILURE;
      } catch (CacheConfigurationException e) {
         ExitCodeResultHandler.fail();
         invocation.errorln(e.getLocalizedMessage());
         return CommandResult.FAILURE;
      } catch (Throwable e) {
         ExitCodeResultHandler.fail();
         // These are unhandled
         Throwable cause = Util.getRootCause(e);
         invocation.errorln(cause.getClass().getSimpleName() + ": " + cause.getLocalizedMessage());
         return CommandResult.FAILURE;
      }
   }

   protected abstract CommandResult exec(ContextAwareCommandInvocation invocation) throws CommandException;
}
