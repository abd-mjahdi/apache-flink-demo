# Apache Flink & Project Guide

## 1. Big Data and Stream Processing from Scratch

In traditional programming, a program reads a fixed file or a database table, processes all the records from start to finish, and exits. That model works well when your data is small and sits still, and in big data it is called batch processing. Even when datasets grow huge, batch systems wait for a large chunk of data to collect before running a job on it.

Real applications often do not work in neat batches. Websites record clicks, servers emit logs, payment systems process transactions, and sensors send measurements continuously without ever stopping. Waiting until the end of the day to process that data means reacting too late. Stream processing solves this by treating data as an endless flow of events and processing every event immediately as it arrives.

When millions of events arrive per second, a single computer runs out of memory and CPU power. Big data frameworks solve this by splitting the data and the work across multiple machines or worker processes while giving you a clean programming model so you do not have to manage network sockets, threads, and partial failures yourself. Apache Flink is one of the main frameworks built specifically for fast, reliable stream processing at scale.

## 2. Apache Flink Principles and Framework Map

At its heart, every Apache Flink application is a pipeline made of three stages: a source that reads incoming data, one or more transformations that reshape, filter, or aggregate the data, and a sink that writes the results somewhere useful such as a database, file, or message queue. You can picture this pipeline as a directed graph where data flows forward from stage to stage.

To run that pipeline across machines, Flink separates coordination from execution using two roles. The JobManager is the brain of the cluster: it takes your Java program, turns it into an execution graph, schedules tasks, and coordinates recovery if something crashes. The TaskManagers are the workers that actually run your code and process the data. Each TaskManager provides a set of task slots, which are slices of execution resources. In this project, Docker Compose starts one JobManager and one TaskManager configured with two task slots.

Because a stream never ends, Flink uses specific core principles to make endless data manageable. The first principle is parallel partitioning through keys. When you count words across multiple workers, you cannot let two different workers keep separate counts for the same word, or the totals will be wrong. Flink solves this with key-based grouping: it hashes each record's key and routes every record with the same key to the exact same parallel worker.

The second principle is windowing. You cannot wait for an infinite stream to finish before returning a word count, so Flink slices the endless stream into finite time buckets called windows. A tumbling window divides time into fixed-size, non-overlapping intervals such as five seconds each. Every word arriving between seconds zero and five belongs to the first window, seconds five to ten belong to the second window, and so on. Once a window closes, Flink emits the final result for that bucket and starts fresh for the next one.

The third principle is how Flink tracks time. Processing time is simply the wall-clock time of the machine running the Flink task at the moment a record is processed. It is fast and requires no extra setup, though results depend on when data arrives. Event time, by contrast, uses a timestamp stored inside the event itself, which is important when events arrive out of order over a network. To handle late arrivals in event time, Flink uses watermarks, which are special markers flowing through the stream that tell an operator how far event time has progressed. This demo keeps things simple and uses processing time with no watermarks.

The fourth principle is state and incremental aggregation. Inside a window, Flink remembers running data such as the current count of each word; this remembered data is called state. Instead of keeping every single occurrence of a word in memory until the window closes, Flink can combine values on the fly as each word arrives, keeping only one running number per word. In production jobs, Flink also uses checkpoints, which periodically save snapshots of state to durable storage so a crashed worker can restart without losing counts. This demo keeps the setup minimal and runs without checkpointing.

To give you the full map of the Apache Flink ecosystem, the foundation underneath everything is Flink's distributed runtime engine with state and checkpointing. On top of that runtime sits the DataStream API, which is the Java and Scala API used in this project for explicit control over streams, keys, windows, and custom sinks. Above the DataStream API sits the Table API and Flink SQL, which let developers write SQL queries over streams instead of Java code. Around those APIs sit Flink's connectors, which link Flink to real-world systems like Kafka, filesystems, and JDBC databases.

## 3. How This Project Fits Together

This project builds a complete mini streaming pipeline inside Docker without needing external message brokers like Kafka. `TextSimulator` generates artificial lines of text at a controlled rate inside Flink itself. `WordCountJob` connects that source to a tokenizer that splits lines into words, groups identical words by key, counts them inside five-second tumbling processing-time windows, and sends each finished count to `PostgresSink`. `PostgresSink` writes every window summary row into the `word_counts` table in PostgreSQL, which is created at startup by `init.sql`.

## 4. Code Walkthrough

### TextSimulator.java

`TextSimulator` acts as the fake data producer for the job by implementing Flink's `GeneratorFunction<Long, String>`. Whenever Flink needs a new input line, it passes an increasing number `index` into the `map` method and expects a `String` back. Because `TextSimulator` implements a Flink function interface, Flink can serialize an instance of it and run it inside a TaskManager.

Inside `VOCABULARY`, the class holds a list of one hundred lowercase words arranged from common English words at the start, through streaming and project terms in the middle, to varied everyday words at the end. In `map`, the code calls `ThreadLocalRandom.current()` rather than creating a new `Random` object on every call, because `ThreadLocalRandom` is fast and safe when Flink runs tasks across threads.

To make the generated stream look closer to natural language rather than flat random noise, `map` chooses a line length between three and ten words with `random.nextInt(3, 11)` and picks word positions using `Math.pow(random.nextDouble(), 1.6) * VOCABULARY.length`. Raising a uniform number between zero and one to the power of 1.6 pulls most picks toward the start of the array while still allowing words from the end to appear occasionally. The `do-while` loop checks `word.equals(prev)` so the same word never repeats twice in a row, and `StringBuilder` joins the chosen words with spaces into one emitted line.

### WordCountJob.java

`WordCountJob` is the entry point that wires the entire streaming pipeline together inside `main`. It begins with `StreamExecutionEnvironment.getExecutionEnvironment()`, which is Flink's standard setup call: if you run the class directly in an IDE it creates a local mini-cluster, and when Docker runs it on the JobManager it automatically connects to the cluster environment.

Next, the job creates a `DataGeneratorSource` wrapping `new TextSimulator()`. The arguments tell Flink to generate up to `Long.MAX_VALUE` records (effectively forever), limit emission to five lines per second using `RateLimiterStrategy.perSecond(5)`, and expect `Types.STRING` output. Flink requires `Types.STRING` explicitly because Java erases generic types at runtime, and Flink needs the exact type information to serialize records efficiently across the network. Calling `env.fromSource(source, WatermarkStrategy.noWatermarks(), "text-simulator")` turns that source into a `DataStream<String>` named `"text-simulator"`, explicitly disabling event-time watermarks because the job uses processing time.

The stream then passes through `.flatMap(new Tokenizer())`. Unlike a regular `map` that turns one input into one output, `flatMap` can emit zero, one, or many records for each input line. The `Tokenizer` class implements `FlatMapFunction<String, Tuple2<String, Long>>`, splits each line using `line.toLowerCase().split("\\W+")` to strip punctuation and normalize casing, skips empty strings, and calls `out.collect(Tuple2.of(word, 1L))` for every word found. Flink provides lightweight classes like `Tuple2` and `Tuple4` whose fields are accessed directly as `f0`, `f1`, `f2`, and `f3`.

After tokenizing, `.keyBy(wordAndOne -> wordAndOne.f0)` groups the stream by field `f0`, which is the word text itself. From this point onward, all pairs for `"flink"` are guaranteed to reach the same worker, all pairs for `"stream"` reach their designated worker, and so on. Then `.window(TumblingProcessingTimeWindows.of(Time.seconds(5)))` places each keyed stream into five-second non-overlapping windows based on the TaskManager's clock.

The `.reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1), new WindowResult())` call combines two things cleanly. First, the lambda function runs incrementally every time a new `(word, 1L)` arrives in the active window, adding the new count to the running total so Flink stores only one running sum per word instead of buffering every raw tuple. Second, once the five-second window ends, Flink passes that single final `Tuple2` to `WindowResult`, a `ProcessWindowFunction`. Inside `WindowResult.process`, `context.window().getStart()` and `context.window().getEnd()` read the window's start and end timestamps in milliseconds and emit a `Tuple4<Long, Long, String, Long>` containing `(windowStart, windowEnd, word, count)`.

Finally, `.addSink(new PostgresSink())` attaches the database writer, and `env.execute("Word count")` launches the job. Nothing actually runs while chaining `fromSource`, `flatMap`, `keyBy`, `window`, `reduce`, and `addSink`; those calls only build Flink's logical pipeline plan. Calling `execute` is what compiles that plan, sends it to the JobManager, and starts streaming.

### PostgresSink.java

`PostgresSink` writes every finished window count into PostgreSQL by extending `RichSinkFunction<Tuple4<Long, Long, String, Long>>`. Flink has a basic `SinkFunction` with only an `invoke` method, and a `RichSinkFunction` that adds lifecycle methods `open` and `close`. Using the rich version is essential here because opening a brand-new database connection for every single row would be terribly slow.

Notice that the fields `connection` and `statement` are marked `transient`. When Flink starts the job, it creates `new PostgresSink()` on the client or JobManager, serializes the object into bytes, and sends those bytes over the network to the TaskManagers. Live network objects like a JDBC `Connection` and `PreparedStatement` cannot be serialized, so `transient` tells Java to skip them during serialization.

Once the `PostgresSink` object arrives on a TaskManager and starts running, Flink calls `open(Configuration parameters)` once per parallel task instance. Inside `open`, the sink opens a JDBC connection using `POSTGRES_URL`, `POSTGRES_USER`, and `POSTGRES_PASSWORD` from the container environment variables and prepares `INSERT INTO word_counts (window_start, window_end, word, word_count) VALUES (?, ?, ?, ?)` once so PostgreSQL can reuse the compiled SQL plan.

For every `Tuple4` emitted by `WindowResult`, Flink calls `invoke`. The method converts the millisecond longs `row.f0` and `row.f1` into `java.sql.Timestamp` values, sets the word string `row.f2` and count `row.f3`, and runs `statement.executeUpdate()` to insert the row into `word_counts`. When the job shuts down or cancels, Flink calls `close()`, which closes the prepared statement and database connection cleanly.
