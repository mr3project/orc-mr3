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

This comparison uses `caef3cf3` (count nulls while populating the bitmap) and its
parent `ec4f04cb` (count non-nulls in a separate pass). Both runs call the
production `DoubleTreeReader` with the same generated input.

From the benchmark branch's repository root, use JDK 21 to build both readers:

```sh
reference_checkout=$(mktemp -d)
git worktree add --detach "$reference_checkout" ec4f04cba6517c913821fd31a5fb3f1cc6f73939
(cd "$reference_checkout/java" && ./mvnw -pl core -am -Dmaven.test.skip=true package)

cd java
./mvnw -Pbenchmark -pl bench/core -am -Dmaven.test.skip=true package
```

Run the same JMH method in separate JVMs:

```sh
benchmark_jar=bench/core/target/orc-benchmarks-core-2.1.2.mr3-uber.jar
reference_jar="$reference_checkout/java/core/target/orc-core-2.1.2.mr3.jar"
benchmark='.*DoubleTreeReaderBenchmark.read$'

java -cp "$benchmark_jar" org.openjdk.jmh.Main "$benchmark" -rf json -rff caef3cf3.json
java -cp "$reference_jar:$benchmark_jar" org.openjdk.jmh.Main "$benchmark" \
  -rf json -rff ec4f04cb.json
```

The benchmark JAR contains the `caef3cf3` reader. Putting the reference ORC Core
JAR first on the classpath makes the second run load the `ec4f04cb` reader.

The benchmark generates 1,024-row batches with 1, 8, 32, or 1,006 non-null doubles.
Each operation reads one batch, including null bitmap population, with a stream
rewind amortized across 32 batches. JMH reports microseconds per batch. The streams
use `CompressionKind.NONE` to measure the reader without codec or filesystem costs.

Use `-p nonNulls=1,8,32` to run only the sparse cases. The benchmark JAR is self-contained
and declares `Multi-Release: true` so the JVM can load versioned dependency classes.

