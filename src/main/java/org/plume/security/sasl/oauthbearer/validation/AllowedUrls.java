package org.plume.security.sasl.oauthbearer.validation;

import lombok.extern.slf4j.Slf4j;

import java.util.Arrays;

import static org.apache.commons.lang3.StringUtils.isBlank;

/**
 * Since Kafka 4.0, built-in JWT retrievers check that token endpoints are explicitly allowed through
 * {@code org.apache.kafka.sasl.oauthbearer.allowed.urls} JVM system property (comma separated list).
 *
 * <p> This class ensures token endpoint URLs are set.
 *
 * <p> Only needed for {@link org.plume.security.sasl.oauthbearer.OauthClientAuthMethod OauthClientAuthMethod.CLIENT_SECRET_BASIC}.
 * {@link org.plume.security.sasl.oauthbearer.OauthClientAuthMethod OauthClientAuthMethod.CLIENT_SECRET_POST}
 * components use their own HTTP client, which Kafka does not check.
 */
@Slf4j
public final class AllowedUrls {

    public static final String ALLOWED_URLS_PROPERTY = "org.apache.kafka.sasl.oauthbearer.allowed.urls";

    public static synchronized void allow(String urlToAllow) {
        String currentValue = System.getProperty(ALLOWED_URLS_PROPERTY);

        if (isBlank(currentValue)) {
            upsert(urlToAllow);
            return;
        }
        if (contains(currentValue, urlToAllow)) {
            return;
        }
        upsert(currentValue + "," + urlToAllow);
    }

    private static boolean contains(String commaSeparatedUrls, String url) {
        return Arrays.stream(commaSeparatedUrls.split(",")).map(String::trim).anyMatch(url::equals);
    }

    private static void upsert(String value) {
        System.setProperty(ALLOWED_URLS_PROPERTY, value);
        log.info("JVM system property {} set to {}", ALLOWED_URLS_PROPERTY, value);
    }
}