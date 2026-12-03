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

import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.ql.io.filter.FilterContext;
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
  private DoubleTreeReader scalarReader;
  private DoubleTreeReader bulkReader;

  @Setup
  public void setup() throws IOException {
    batch.cols[0] = result;
    Random random = new Random(42);
    boolean[] mask = new boolean[BATCH_SIZE];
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
        for (boolean isNull : mask) {
          present.write(isNull ? 0 : 1);
          if (!isNull) {
            data.putDouble(random.nextDouble());
          }
        }
      }
      present.flush();
    }
    ByteBuffer present = presentBuffer.getByteBuffer();
    data.flip();

    ReaderContext context = new ReaderContext();
    scalarReader = new ScalarDoubleTreeReader(
        inputStream("PRESENT", present), inputStream("DATA", data), context);
    bulkReader = new DoubleTreeReader(
        0, inputStream("PRESENT", present), inputStream("DATA", data), context);
    verifyResults();
  }

  private static InStream inputStream(String name, ByteBuffer data) {
    return InStream.create(name, new BufferChunk(data.duplicate(), 0), 0, data.remaining());
  }

  private void verifyResults() throws IOException {
    DoubleColumnVector expected = new DoubleColumnVector(BATCH_SIZE);
    for (int i = 0; i < BATCHES_PER_INVOCATION; i++) {
      scalarReader.nextVector(expected, null, BATCH_SIZE, batch, ReadPhase.ALL);
      bulkReader.nextVector(result, null, BATCH_SIZE, batch, ReadPhase.ALL);
      if (expected.noNulls != result.noNulls || expected.isRepeating != result.isRepeating ||
          !Arrays.equals(expected.isNull, result.isNull) ||
          !Arrays.equals(expected.vector, result.vector)) {
        throw new IllegalStateException("Readers disagree on generated batch " + i);
      }
    }
  }

  @Benchmark
  @OperationsPerInvocation(BATCHES_PER_INVOCATION)
  public void scalar(Blackhole blackhole) throws IOException {
    readBatches(scalarReader, blackhole);
  }

  @Benchmark
  @OperationsPerInvocation(BATCHES_PER_INVOCATION)
  public void bulk(Blackhole blackhole) throws IOException {
    readBatches(bulkReader, blackhole);
  }

  private void readBatches(DoubleTreeReader reader, Blackhole blackhole) throws IOException {
    reader.seek(START, ReadPhase.ALL);
    for (int i = 0; i < BATCHES_PER_INVOCATION; i++) {
      reader.nextVector(result, null, BATCH_SIZE, batch, ReadPhase.ALL);
      blackhole.consume(result.vector);
    }
  }

  // The unfiltered double reader from 4feb198e, including its original null bitmap pass.
  private static final class ScalarDoubleTreeReader extends DoubleTreeReader {
    private final SerializationUtils utils = new SerializationUtils();

    private ScalarDoubleTreeReader(InStream present, InStream data, ReaderContext context)
        throws IOException {
      super(0, present, data, context);
    }

    @Override
    public void nextVector(ColumnVector previous, boolean[] parentNulls, int batchSize,
                           FilterContext filterContext, ReadPhase readPhase) throws IOException {
      DoubleColumnVector result = (DoubleColumnVector) previous;
      result.noNulls = true;
      boolean allNull = true;
      for (int i = 0; i < batchSize; i++) {
        if (parentNulls == null || !parentNulls[i]) {
          if (present.next() != 1) {
            result.noNulls = false;
            result.isNull[i] = true;
          } else {
            result.isNull[i] = false;
            allNull = false;
          }
        } else {
          result.noNulls = false;
          result.isNull[i] = true;
        }
      }
      result.isRepeating = !result.noNulls && allNull;

      if (result.noNulls) {
        double[] values = result.vector;
        utils.readDoubles(stream, values, batchSize);
        boolean repeating = batchSize > 1;
        for (int i = 1; repeating && i < batchSize; i++) {
          repeating = values[0] == values[i];
        }
        result.isRepeating = repeating;
      } else {
        boolean allNulls = true;
        for (int i = 0; i < batchSize && batchSize <= result.isNull.length; i++) {
          allNulls = allNulls & result.isNull[i];
        }
        if (allNulls) {
          result.vector[0] = Double.NaN;
          result.isRepeating = true;
        } else {
          result.isRepeating = false;
          for (int i = 0; batchSize <= result.isNull.length &&
              batchSize <= result.vector.length && i < batchSize; i++) {
            if (!result.isNull[i]) {
              result.vector[i] = utils.readDouble(stream);
            } else {
              result.vector[i] = Double.NaN;
            }
          }
        }
      }
    }
  }
}
