package org.plume.common;

import lombok.NonNull;

public class Constants {

    public static final String ACKS = "all";
    public static final Integer MAX_RETRIES = 3;
    public static final Integer MAX_REPLAYS = 3;

    private static final String DEAD_LETTER_QUEUE_SUFFIX = "_dlq";
    private static final String ERROR_SUFFIX = "_err";

    public static String getOrInferDlqTopic(String dlqTopic, String originalTopic) {
        return dlqTopic != null
            ? dlqTopic : originalTopic + DEAD_LETTER_QUEUE_SUFFIX;
    }

    public static String getOrInferErrorTopic(String errorTopic, String originalTopic) {
        return errorTopic != null
            ? errorTopic : originalTopic + ERROR_SUFFIX;
    }

    public static <T> T setOrDefault(T value, @NonNull T defaultValue) {
        return value != null ? value : defaultValue;
    }
}
