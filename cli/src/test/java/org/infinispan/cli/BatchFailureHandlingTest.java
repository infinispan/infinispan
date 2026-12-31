package org.infinispan.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

import org.infinispan.cli.commands.CLI;
import org.infinispan.cli.test.AeshTestShell;
import org.infinispan.commons.util.Util;
import org.infinispan.testing.Testing;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;

@Cli
public class BatchFailureHandlingTest {
   @Test
   public void testBatchFailureHandling() {
      File workingDir = new File(Testing.tmpDirectory(BatchFailureHandlingTest.class));
      Util.recursiveFileRemove(workingDir);
      workingDir.mkdirs();
      Properties properties = new Properties(System.getProperties());
      properties.put("cli.dir", workingDir.getAbsolutePath());
      AeshTestShell shell = new AeshTestShell();
      String path = BatchFailureHandlingTest.class.getClassLoader().getResource("fail.batch").getPath();
      assertEquals(1, CLI.main(shell, properties, "--on-error=FAIL_FAST", "-f", path));
      shell.assertContains("fail.batch, line 1: 'fail'");
      shell.clear();
      assertEquals(0, CLI.main(shell, properties, "--on-error=IGNORE", "-f", path));
      shell.assertContains("fail.batch, line 1: 'fail'");
      shell.assertContains("pass");
      shell.clear();
      assertEquals(1, CLI.main(shell, properties, "--on-error=FAIL_AT_END", "-f", path));
      shell.assertContains("fail.batch, line 1: 'fail'");
      shell.assertContains("pass");
      shell.clear();
   }

   @Test
   public void testBatchCommandFailurePropagatesToExitCode() throws Exception {
      File workingDir = new File(Testing.tmpDirectory(BatchFailureHandlingTest.class));
      Util.recursiveFileRemove(workingDir);
      workingDir.mkdirs();
      Properties properties = new Properties(System.getProperties());
      properties.put("cli.dir", workingDir.getAbsolutePath());
      // config convert on a missing file fails inside the command without
      // throwing out of it; the batch must still report the failure
      Path batch = workingDir.toPath().resolve("fail-command.batch");
      Files.writeString(batch, "config convert non-existent-config.yaml -f xml -o /dev/null\necho pass\n");
      AeshTestShell shell = new AeshTestShell();
      assertEquals(1, CLI.main(shell, properties, "--on-error=FAIL_FAST", "-f", batch.toString()));
      shell.assertContains("fail-command.batch, line 1:");
      shell.assertNotContains("pass");
      shell.clear();
      assertEquals(0, CLI.main(shell, properties, "--on-error=IGNORE", "-f", batch.toString()));
      shell.assertContains("pass");
      shell.clear();
      assertEquals(1, CLI.main(shell, properties, "--on-error=FAIL_AT_END", "-f", batch.toString()));
      shell.assertContains("pass");
      shell.clear();
   }
}
