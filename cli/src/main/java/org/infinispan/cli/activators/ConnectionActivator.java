package org.infinispan.cli.activators;

import org.aesh.command.impl.internal.ParsedCommand;
import org.infinispan.cli.Context;
import org.infinispan.cli.connection.Connection;

public class ConnectionActivator implements ContextAwareCommandActivator {

   private Context context;

   @Override
   public boolean isActivated(ParsedCommand parsedCommand) {
      // In batch mode or when no connection is required, the context may be null. Commands which need a connection are
      // only activated once it has been established, so a configured but not yet established connection is established
      // here.
      if (context == null) {
         return true;
      }
      Connection connection = context.connection();
      return connection != null && connection.isConnected();
   }

   @Override
   public void setContext(Context context) {
      this.context = context;
   }
}
