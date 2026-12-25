package org.infinispan.testcontainers;

import java.io.IOException;
import java.net.InetAddress;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.command.InspectContainerResponse;
import com.github.dockerjava.api.exception.NotFoundException;
import com.github.dockerjava.api.model.ContainerNetwork;

/**
 * We can stop a container by doing rest calls. In this case, the TestContainers will have a wrong state.
 * Also, the TestContainers stop method is killing the container. See: https://github.com/testcontainers/testcontainers-java/issues/2608
 *
 * @since 16.0
 */
public class InfinispanGenericContainer {

   private static final int THREAD_DUMP_TIMEOUT_SECONDS = 30;

   private final GenericContainer genericContainer;
   private final String containerId;
   private boolean isKilled = false;

   public InfinispanGenericContainer(GenericContainer genericContainer) {
      this.containerId = genericContainer.getContainerId();
      this.genericContainer = genericContainer;
   }

   public String getContainerId() {
      return containerId;
   }

   public void pause() {
      dockerClient().pauseContainerCmd(this.containerId).exec();
   }

   public void resume() {
      dockerClient().unpauseContainerCmd(this.containerId).exec();
   }

   public void start() {
      if (!isRunning()) {
         dockerClient().startContainerCmd(this.containerId).exec();
      }
   }

   public void stop() {
      // it could be stopped by the rest call and then NotModifiedException will be throw
      if (isRunning()) {
         dockerClient().stopContainerCmd(this.containerId).exec();
      }
   }

   public void kill() {
      dockerClient().killContainerCmd(this.containerId).exec();
      genericContainer.stop(); // we need clean the TestContainers resources
   }

   public boolean isRunning() {
      InspectContainerResponse containerInfo = containerInfo();
      return containerInfo != null ? containerInfo.getState().getRunning() : false;
   }

   public boolean isPaused() {
      InspectContainerResponse containerInfo = containerInfo();
      return containerInfo != null ? containerInfo.getState().getPaused() : false;
   }

   public boolean isKilled() {
      return isKilled;
   }

   public void setKilled(boolean isKilled) {
      this.isKilled = isKilled;
   }

   public ContainerNetwork getContainerNetwork() {
      InspectContainerResponse containerInfo = containerInfo();
      if (containerInfo == null) {
         throw new NullPointerException(String.format("The requested container %s have an invalid state", this.containerId));
      }
      return containerInfo.getNetworkSettings().getNetworks().values().iterator().next();
   }

   public InetAddress getIpAddress() {
      // We talk directly to the container, and not through forwarded addresses on localhost because of
      // https://github.com/testcontainers/testcontainers-java/issues/452
      return unchecked(() -> InetAddress.getByName(getNetworkIpAddress()));
   }

   // Copied from org.infinispan.testing.Exceptions
   <T> T unchecked(Callable<T> callable) {
      try {
         return callable.call();
      } catch (InterruptedException e) {
         Thread.currentThread().interrupt();
         throw new RuntimeException(e);
      } catch (ExecutionException e) {
         Throwable cause = e.getCause();
         throw (cause instanceof RuntimeException) ? (RuntimeException) cause : new RuntimeException(cause);
      } catch (RuntimeException e) {
         throw e;
      } catch (Throwable t) {
         throw new RuntimeException(t);
      }
   }

   public String getNetworkIpAddress() {
      return getNetworkIpAddresses().values().iterator().next();
   }

   public Map<String, String> getNetworkIpAddresses() {
      InspectContainerResponse containerInfo = containerInfo();
      if (containerInfo == null) {
         throw new NullPointerException(String.format("The requested container %s have an invalid state", this.containerId));
      }
      /*
       * when the container is not running it will return an empty string
       * an empty string will be translated to localhost/127.0.0.1:11222
       * everything will fail because this is a test that is running in a container
       * failing fast with the error message can help you to not waste time
       */
      if (!containerInfo.getState().getRunning()) {
         throw new IllegalStateException("Server must be running");
      }
      return containerInfo.getNetworkSettings().getNetworks().entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().getIpAddress()));
   }

   public InspectContainerResponse containerInfo() {
      InspectContainerResponse containerInfo;
      try {
         containerInfo = dockerClient().inspectContainerCmd(this.containerId).exec();
      } catch (NotFoundException e) { // the container could be removed or not available
         containerInfo = null;
      }
      return containerInfo;
   }

   public String getLogs() {
      return this.genericContainer.getLogs();
   }

   public int getMappedPort(int port) {
      return this.genericContainer.getMappedPort(port);
   }

   /**
    * Takes a thread dump of the server JVM running in this container.
    *
    * <p>
    * The dump is taken with {@code jcmd} from the JDK the image ships, rather than through the server's own
    * {@code bin/report.sh}, because that script also needs {@code gzip}, which released server images do not
    * all have. {@code jcmd -l} lists the JVMs it can attach to and always lists itself, so the first entry
    * that is not {@code jcmd} is the server.
    * </p>
    *
    * <p>
    * A dump is usually wanted when the server is already in trouble, and attaching to a JVM in that state can
    * itself block, so each step is bounded by {@code timeout}. Exceeding it exits non-zero like any other
    * failure.
    * </p>
    *
    * @return The thread dump.
    * @throws IOException If the command could not be run in the container, or did not succeed.
    * @throws InterruptedException If interrupted while waiting for the command.
    */
   public String threadDump() throws IOException, InterruptedException {
      Container.ExecResult result = genericContainer.execInContainer("sh", "-c",
            "JCMD=\"$JAVA_HOME\"/bin/jcmd; " +
                  "PID=$(timeout " + THREAD_DUMP_TIMEOUT_SECONDS + " \"$JCMD\" -l | grep -v jdk.jcmd | head -1 | cut -d' ' -f1); " +
                  "timeout " + THREAD_DUMP_TIMEOUT_SECONDS + " \"$JCMD\" \"$PID\" Thread.print");
      if (result.getExitCode() != 0) {
         throw new IOException("jcmd exited with " + result.getExitCode() + ": " + result.getStderr());
      }
      return result.getStdout();
   }

   private DockerClient dockerClient() {
      return DockerClientFactory.instance().client();
   }

   public GenericContainer getGenericContainer() {
      return genericContainer;
   }

   public void uploadCoverageInfoToHost(String containerPath, String destinationPath) {
      this.genericContainer.copyFileFromContainer(containerPath, destinationPath);
   }
}
