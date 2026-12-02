package com.example.wordcount;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/** Counts words in 5-second tumbling windows and stores the counts in PostgreSQL. */
public class WordCountJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        DataGeneratorSource<String> source = new DataGeneratorSource<>(
                new TextSimulator(),
                Long.MAX_VALUE,
                RateLimiterStrategy.perSecond(5),
                Types.STRING);

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "text-simulator")
                .flatMap(new Tokenizer())
                .keyBy(wordAndOne -> wordAndOne.f0)
                .window(TumblingProcessingTimeWindows.of(Time.seconds(5)))
                .reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1), new WindowResult())
                .addSink(new PostgresSink());

        env.execute("Word count");
    }

    /** Splits a line into lowercase words and emits (word, 1) for each one. */
    private static class Tokenizer implements FlatMapFunction<String, Tuple2<String, Long>> {
        @Override
        public void flatMap(String line, Collector<Tuple2<String, Long>> out) {
            for (String word : line.toLowerCase().split("\\W+")) {
                if (!word.isEmpty()) {
                    out.collect(Tuple2.of(word, 1L));
                }
            }
        }
    }

    /** Attaches the window boundaries to the reduced count: (windowStart, windowEnd, word, count). */
    private static class WindowResult extends ProcessWindowFunction<
            Tuple2<String, Long>, Tuple4<Long, Long, String, Long>, String, TimeWindow> {
        @Override
        public void process(
                String word,
                Context context,
                Iterable<Tuple2<String, Long>> counts,
                Collector<Tuple4<Long, Long, String, Long>> out) {
            Tuple2<String, Long> total = counts.iterator().next();
            out.collect(Tuple4.of(context.window().getStart(), context.window().getEnd(), word, total.f1));
        }
    }
}
