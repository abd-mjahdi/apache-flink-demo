package com.example.wordcount;

import org.apache.flink.connector.datagen.source.GeneratorFunction;

import java.util.concurrent.ThreadLocalRandom;

/** Simulates text input by producing a random line of a few words on every call. */
public class TextSimulator implements GeneratorFunction<Long, String> {

    private static final String[] VOCABULARY = {
            "flink", "stream", "window", "word", "count", "postgres", "docker", "java"
    };

    @Override
    public String map(Long index) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        int wordsInLine = random.nextInt(3, 8);

        StringBuilder line = new StringBuilder();
        for (int i = 0; i < wordsInLine; i++) {
            if (i > 0) {
                line.append(' ');
            }
            line.append(VOCABULARY[random.nextInt(VOCABULARY.length)]);
        }
        return line.toString();
    }
}
