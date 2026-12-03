# File Format Benchmarks

These big data file format benchmarks, compare:

* Avro
* Json
* ORC
* Parquet

There are three sub-modules to try to mitigate dependency hell:

* core - the shared part of the benchmarks
* hive - the Hive benchmarks
* spark - the Spark benchmarks

To build this library, run the following in the parent directory:

```
% ./mvnw clean package -Pbenchmark -DskipTests
% cd bench
```

To fetch the source data:

```% ./fetch-data.sh```

> :warning: Script will fetch 4GB of data

To generate the derived data:

```% java -jar core/target/orc-benchmarks-core-*-uber.jar generate data```

To run a scan of all of the data:

```% java -jar core/target/orc-benchmarks-core-*-uber.jar scan data```

To run full read benchmark:

```% java -jar hive/target/orc-benchmarks-hive-*-uber.jar read-all data```

To run a write benchmark:

```% java -jar hive/target/orc-benchmarks-hive-*-uber.jar write data```

To run column projection benchmark:

```% java -jar hive/target/orc-benchmarks-hive-*-uber.jar read-some data```

To run decimal/decimal64 benchmark:

```% java -jar hive/target/orc-benchmarks-hive-*-uber.jar decimal data```

To run row-filter benchmark:

```% java -jar hive/target/orc-benchmarks-hive-*-uber.jar row-filter data```

To run spark benchmark:

```% java -jar spark/target/orc-benchmarks-spark-${ORC_VERSION}.jar spark data```

## Mixed-null double reader benchmark

From the `java` directory, build and run with JDK 21:

```sh
./mvnw -Pbenchmark -pl bench/core -am -Dmaven.test.skip=true package
java -cp bench/core/target/orc-benchmarks-core-2.1.2.mr3-uber.jar \
  org.openjdk.jmh.Main '.*DoubleTreeReaderBenchmark.*'
```

The benchmark generates 1,024-row batches with 1, 8, 32, or 1,006 non-null doubles.
It compares the scalar mixed-null path from `4feb198e` with the current bulk reader on
the same in-memory `PRESENT` and `DATA` streams. Each operation reads one batch,
including null bitmap population, with a stream rewind amortized across 32 batches.
JMH reports microseconds per batch. The streams use `CompressionKind.NONE` to measure
the reader without codec or filesystem costs.

Use `-p nonNulls=1,8,32` to run only the sparse cases. The benchmark JAR is self-contained
and declares `Multi-Release: true` so the JVM can load versioned dependency classes.

