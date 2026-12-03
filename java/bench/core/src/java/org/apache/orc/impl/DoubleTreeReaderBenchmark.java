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

package org.apache.orc.impl;

import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.impl.TreeReaderFactory.DoubleTreeReader;
import org.apache.orc.impl.TreeReaderFactory.ReaderContext;
import org.apache.orc.impl.reader.tree.TypeReader.ReadPhase;
import org.apache.orc.impl.writer.StreamOptions;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.TimeUnit;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
@State(Scope.Thread)
public class DoubleTreeReaderBenchmark {
  private static final int BATCH_SIZE = 1024;
  private static final int BATCHES_PER_INVOCATION = 32;
  private static final PositionProvider START = () -> 0;

  @Param({"1", "8", "32", "1006"})
  public int nonNulls;

  private final DoubleColumnVector result = new DoubleColumnVector(BATCH_SIZE);
  private final VectorizedRowBatch batch = new VectorizedRowBatch(1, BATCH_SIZE);
  private DoubleTreeReader reader;

  @Setup
  public void setup() throws IOException {
    batch.cols[0] = result;
    Random random = new Random(42);
    boolean[] mask = new boolean[BATCH_SIZE];
    double[][] expected = new double[BATCHES_PER_INVOCATION][BATCH_SIZE];
    ByteBuffer data = ByteBuffer.allocate(BATCHES_PER_INVOCATION * nonNulls * Double.BYTES)
        .order(ByteOrder.LITTLE_ENDIAN);
    PhysicalFsWriter.BufferedStream presentBuffer = new PhysicalFsWriter.BufferedStream();
    StreamOptions options = new StreamOptions(256 * 1024);
    try (OutStream stream = new OutStream("PRESENT", options, presentBuffer)) {
      BitFieldWriter present = new BitFieldWriter(stream, 1);
      for (int i = 0; i < BATCHES_PER_INVOCATION; i++) {
        Arrays.fill(mask, 0, nonNulls, false);
        Arrays.fill(mask, nonNulls, BATCH_SIZE, true);
        for (int row = BATCH_SIZE - 1; row > 0; row--) {
          int other = random.nextInt(row + 1);
          boolean value = mask[row];
          mask[row] = mask[other];
          mask[other] = value;
        }
        for (int row = 0; row < BATCH_SIZE; row++) {
          present.write(mask[row] ? 0 : 1);
          if (mask[row]) {
            expected[i][row] = Double.NaN;
          } else {
            double value = random.nextDouble();
            expected[i][row] = value;
            data.putDouble(value);
          }
        }
      }
      present.flush();
    }
    ByteBuffer present = presentBuffer.getByteBuffer();
    data.flip();

    reader = new DoubleTreeReader(
        0, inputStream("PRESENT", present), inputStream("DATA", data), new ReaderContext());
    verifyResults(expected);
  }

  private static InStream inputStream(String name, ByteBuffer data) {
    return InStream.create(name, new BufferChunk(data.duplicate(), 0), 0, data.remaining());
  }

  private void verifyResults(double[][] expected) throws IOException {
    for (int i = 0; i < BATCHES_PER_INVOCATION; i++) {
      reader.nextVector(result, null, BATCH_SIZE, batch, ReadPhase.ALL);
      for (int row = 0; row < BATCH_SIZE; row++) {
        int index = result.isRepeating ? 0 : row;
        boolean isNull = !result.noNulls && result.isNull[index];
        double expectedValue = expected[i][row];
        if (isNull != Double.isNaN(expectedValue) ||
            Double.compare(result.vector[index], expectedValue) != 0) {
          throw new IllegalStateException("Unexpected value in generated batch " + i +
              " at row " + row);
        }
      }
    }
  }

  @Benchmark
  @OperationsPerInvocation(BATCHES_PER_INVOCATION)
  public void read(Blackhole blackhole) throws IOException {
    reader.seek(START, ReadPhase.ALL);
    for (int i = 0; i < BATCHES_PER_INVOCATION; i++) {
      reader.nextVector(result, null, BATCH_SIZE, batch, ReadPhase.ALL);
      blackhole.consume(result.vector);
    }
  }
}
