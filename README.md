# Flink Word Count to PostgreSQL

A minimal Apache Flink streaming project. It generates simulated text, counts words in 5-second tumbling windows, and stores each window's counts in PostgreSQL.

## Architecture

```
TextSimulator -> split into words -> keyBy word -> 5s tumbling window count -> PostgreSQL
 (Flink source)     (flatMap)                        (processing time)         (word_counts)
```

- `TextSimulator` is a Flink data generator source that emits a random line of text 5 times per second.
- `WordCountJob` is the single streaming job. It splits lines into words, groups identical words, counts them per window, and passes the results to the sink.
- `PostgresSink` inserts one row per word per window using plain JDBC.
- `init.sql` creates the `word_counts` table when the PostgreSQL container first starts.

The simulator runs inside the Flink job, so Docker Compose only needs three services: `postgres`, `jobmanager` and `taskmanager`.

## Table

| Column         | Description                    |
|----------------|--------------------------------|
| `id`           | Auto-generated primary key     |
| `window_start` | Start of the 5-second window   |
| `window_end`   | End of the 5-second window     |
| `word`         | The counted word               |
| `word_count`   | Occurrences within the window  |

## Run

Requires Docker with Docker Compose. The job jar is built inside the Docker image, so no local Java or Maven is needed.

```
docker compose up --build
```

After a few seconds, query the results from another terminal:

```
docker compose exec postgres psql -U flink -d wordcount \
  -c "SELECT * FROM word_counts ORDER BY window_start DESC, word_count DESC LIMIT 20;"
```

Stop and remove everything:

```
docker compose down
```

## Project layout

```
.
├── Dockerfile
├── docker-compose.yml
├── init.sql
├── pom.xml
└── src/main/java/com/example/wordcount
    ├── PostgresSink.java
    ├── TextSimulator.java
    └── WordCountJob.java
```
