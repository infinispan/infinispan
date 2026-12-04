package org.infinispan.cli.impl;

import java.io.Console;
import java.io.IOException;
import java.nio.charset.Charset;

import org.aesh.readline.prompt.Prompt;
import org.aesh.terminal.tty.TerminalConnection;
import org.aesh.terminal.utils.Parser;
import org.infinispan.cli.logging.Messages;

/**
 * @since 14.0
 **/
public class CliShell extends AeshDelegatingShell {
   public CliShell() throws IOException {
      super(new TerminalConnection(Charset.defaultCharset(), System.in, System.out));
   }

   @Override
   public String readLine(Prompt prompt) throws InterruptedException {
      if (!getConnection().reading()) {
         // The readline loop is not running, for example when the CLI is executing a command
         // before starting the interactive console. Reading from the terminal connection would
         // block forever because nothing is consuming its input, so read from the process
         // console instead.
         Console console = System.console();
         if (console == null) {
            throw Messages.MSG.cannotReadInputNonInteractive();
         }
         if (prompt != null) {
            console.writer().print(Parser.fromCodePoints(prompt.getANSI()));
            console.writer().flush();
            if (prompt.isMasking()) {
               char[] password = console.readPassword();
               return password == null ? null : new String(password);
            }
         }
         return console.readLine();
      }
      return super.readLine(prompt);
   }
}
