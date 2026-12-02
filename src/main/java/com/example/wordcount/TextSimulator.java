package com.example.wordcount;

import org.apache.flink.connector.datagen.source.GeneratorFunction;

import java.util.concurrent.ThreadLocalRandom;

/** Simulates text input by producing a random line of a few words on every call. */
public class TextSimulator implements GeneratorFunction<Long, String> {

    private static final String[] VOCABULARY = {
            // Common everyday words (higher weight via skewed index)
            "the", "and", "to", "in", "of", "with", "for", "on", "from", "is",
            "that", "this", "by", "as", "at", "or", "are", "was", "it", "an",
            // Original & streaming domain words
            "flink", "stream", "window", "word", "count", "postgres", "docker", "java",
            "data", "event", "message", "query", "table", "record", "metric", "pipeline",
            "cluster", "server", "cloud", "network", "queue", "batch", "signal", "spark",
            // Natural verbs, nouns, and adjectives for variety
            "time", "morning", "coffee", "river", "mountain", "forest", "harbor", "bridge",
            "market", "street", "library", "music", "story", "letter", "journal", "paper",
            "garden", "weather", "rain", "wind", "sunlight", "horizon", "journey", "beacon",
            "write", "read", "build", "share", "watch", "listen", "gather", "explore",
            "flow", "drift", "shift", "launch", "search", "discover", "create", "follow",
            "quiet", "bright", "steady", "gentle", "swift", "fresh", "clear", "warm",
            "open", "simple", "live", "daily", "today", "always", "often", "never"
    };

    @Override
    public String map(Long index) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        int wordsInLine = random.nextInt(3, 11);

        StringBuilder line = new StringBuilder();
        String prev = null;
        for (int i = 0; i < wordsInLine; i++) {
            String word;
            do {
                int pos = (int) (Math.pow(random.nextDouble(), 1.6) * VOCABULARY.length);
                word = VOCABULARY[pos];
            } while (word.equals(prev));
            prev = word;

            if (i > 0) {
                line.append(' ');
            }
            line.append(word);
        }
        return line.toString();
    }
}
