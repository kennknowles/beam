/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.runners.prism;

import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkArgument;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.OptionalInt;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.beam.runners.portability.PortableRunner;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.PipelineRunner;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PortablePipelineOptions;
import org.apache.beam.sdk.util.construction.Environments;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Strings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link PipelineRunner} executed on Prism. Downloads, prepares, and executes the Prism service
 * on behalf of the developer when {@link PipelineRunner#run}ning the pipeline. If users want to
 * submit to an already running Prism service, use the {@link PortableRunner} with the {@link
 * PortablePipelineOptions#getJobEndpoint()} option instead. Prism is a {@link
 * org.apache.beam.runners.portability.PortableRunner} maintained at <a
 * href="https://github.com/apache/beam/tree/master/sdks/go/cmd/prism">sdks/go/cmd/prism</a>. For
 * testing, use {@link TestPrismRunner}.
 */
public class PrismRunner extends PipelineRunner<PipelineResult> {

  private static final Logger LOG = LoggerFactory.getLogger(PrismRunner.class);

  private final PrismPipelineOptions prismPipelineOptions;

  protected PrismRunner(PrismPipelineOptions prismPipelineOptions) {
    this.prismPipelineOptions = prismPipelineOptions;
  }

  PrismPipelineOptions getPrismPipelineOptions() {
    return prismPipelineOptions;
  }

  /**
   * Invoked from {@link Pipeline#run} where {@link PrismRunner} instantiates using {@link
   * PrismPipelineOptions} configuration details.
   */
  public static PrismRunner fromOptions(PipelineOptions options) {
    PrismPipelineOptions prismPipelineOptions = options.as(PrismPipelineOptions.class);
    validate(prismPipelineOptions);
    assignDefaultsIfNeeded(prismPipelineOptions);
    return new PrismRunner(prismPipelineOptions);
  }

  private static void validate(PrismPipelineOptions options) {
    checkArgument(
        Strings.isNullOrEmpty(options.getJobEndpoint()),
        "when specifying --jobEndpoint, use --runner=PortableRunner instead");
  }

  @Override
  public PipelineResult run(Pipeline pipeline) {
    LOG.info(
        "running Pipeline using {}: defaultEnvironmentType: {}, jobEndpoint: {}",
        PortableRunner.class.getName(),
        prismPipelineOptions.getDefaultEnvironmentType(),
        prismPipelineOptions.getJobEndpoint());

    try {
      PrismExecutor executor = startPrism();
      PortableRunner delegate = PortableRunner.fromOptions(prismPipelineOptions);
      return new PrismPipelineResult(delegate.run(pipeline), executor::stop);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  PrismExecutor startPrism() throws IOException {
    checkInterrupted();
    PrismLocator locator = new PrismLocator(prismPipelineOptions);
    String command = locator.resolve();
    long deadline =
        System.nanoTime() + TimeUnit.SECONDS.toNanos(prismPipelineOptions.getJobServerTimeout());
    Path portDir = Files.createTempDirectory("beam-prism-port-");
    Path portFile = portDir.resolve("job_port");
    PrismExecutor executor =
        PrismExecutor.builder()
            .setCommand(command)
            .setArguments(
                Arrays.asList(
                    String.format(PrismExecutor.JOB_PORT_FLAG_TEMPLATE, 0),
                    String.format(PrismExecutor.JOB_PORT_FILE_FLAG_TEMPLATE, portFile),
                    String.format(
                        PrismExecutor.SERVE_HTTP_FLAG_TEMPLATE,
                        prismPipelineOptions.getEnableWebUI()),
                    String.format(
                        PrismExecutor.IDLE_SHUTDOWN_TIMEOUT,
                        prismPipelineOptions.getIdleShutdownTimeout()),
                    String.format(
                        PrismExecutor.LOG_LEVEL_FLAG_TEMPLATE,
                        prismPipelineOptions.getPrismLogLevel())))
            .build();
    boolean ready = false;
    try {
      executor.execute();
      OptionalInt port = waitForPortFile(executor, portFile, deadline);
      if (port.isPresent() && executor.isAlive()) {
        prismPipelineOptions.setJobEndpoint("localhost:" + port.getAsInt());
        ready = true;
        return executor;
      }
      throw new IOException(
          "Prism did not write its JobService port file before exiting or timing out");
    } finally {
      if (!ready) {
        executor.stop();
      }
      deleteQuietly(portDir);
    }
  }

  private static OptionalInt waitForPortFile(PrismExecutor executor, Path portFile, long deadline)
      throws IOException {
    while (executor.isAlive()) {
      checkInterrupted();
      if (Files.exists(portFile)) {
        return OptionalInt.of(parsePort(portFile));
      }
      if (System.nanoTime() >= deadline) {
        return OptionalInt.empty();
      }
      try {
        Thread.sleep(10);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new InterruptedIOException("Interrupted while waiting for Prism's JobService");
      }
    }
    return OptionalInt.empty();
  }

  private static int parsePort(Path portFile) throws IOException {
    String content = new String(Files.readAllBytes(portFile), StandardCharsets.UTF_8).trim();
    try {
      int port = Integer.parseInt(content);
      if (port < 1 || port > 65535) {
        throw new IOException("Prism wrote out-of-range JobService port: " + content);
      }
      return port;
    } catch (NumberFormatException e) {
      throw new IOException("Prism wrote invalid JobService port: " + content, e);
    }
  }

  private static void deleteQuietly(Path directory) {
    try (Stream<Path> entries = Files.list(directory)) {
      for (Path entry : entries.toArray(Path[]::new)) {
        Files.deleteIfExists(entry);
      }
      Files.deleteIfExists(directory);
    } catch (IOException e) {
      LOG.debug("Failed to delete temporary Prism port directory {}", directory, e);
    }
  }

  private static void checkInterrupted() throws InterruptedIOException {
    if (Thread.currentThread().isInterrupted()) {
      throw new InterruptedIOException("Interrupted while starting Prism's JobService");
    }
  }

  private static void assignDefaultsIfNeeded(PrismPipelineOptions prismPipelineOptions) {
    if (Strings.isNullOrEmpty(prismPipelineOptions.getDefaultEnvironmentType())) {
      prismPipelineOptions.setDefaultEnvironmentType(Environments.ENVIRONMENT_LOOPBACK);
    }
  }
}
