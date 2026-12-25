package org.plume.security.sasl.oauthbearer;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.common.security.oauthbearer.JwtRetriever;
import org.apache.kafka.common.security.oauthbearer.JwtRetrieverException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import javax.security.auth.login.AppConfigurationEntry;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.kafka.common.config.SaslConfigs.*;

/**
 * Custom {@link JwtRetriever} implementation to retrieve OAuth access token,
 * by sending the client credentials in the token request body ({@code client_secret_post}).
 * Kafka's built-in retriever only supports HTTP Basic authentication.
 *
 * <p> Plugged through {@code sasl.oauthbearer.jwt.retriever.class}.
 *
 * <p> Credentials are read from specific {@code sasl.oauthbearer.client.credentials.*} and {@code sasl.oauthbearer.scope} configuration properties,
 * falling back to JAAS options {@code clientId} / {@code clientSecret} / {@code scope}.
 *
 * <p> Transient failures are retried according to {@code sasl.login.retry.backoff.ms} & {@code sasl.login.retry.backoff.max.ms}.
 */
@Slf4j
public class CustomClientCredentialsJwtRetriever implements JwtRetriever {

    private static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration DEFAULT_READ_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration DEFAULT_LIFETIME = Duration.ofMinutes(1);
    private static final Duration DEFAULT_INITIAL_BACKOFF = Duration.ofMillis(100);
    private static final Duration DEFAULT_MAX_BACKOFF = Duration.ofSeconds(10);

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private HttpClient httpClient;

    private String tokenEndpointUrl;
    private String clientId;
    private String clientSecret;
    private String scope;
    private Duration requestTimeout;
    private RetryPolicy retryPolicy;


    @Override
    public void configure(Map<String, ?> configs, String saslMechanism, List<AppConfigurationEntry> jaasConfigEntries) {

        if (!"OAUTHBEARER".equalsIgnoreCase(saslMechanism)) {
            throw new IllegalArgumentException(
                String.format("Unsupported SASL mechanism: %s", saslMechanism));
        }

        Map<String, String> jaasOptions = extractJaasOptions(jaasConfigEntries);

        this.tokenEndpointUrl = getString(configs, SASL_OAUTHBEARER_TOKEN_ENDPOINT_URL);
        this.clientId = firstNonNull(getString(configs, SASL_OAUTHBEARER_CLIENT_CREDENTIALS_CLIENT_ID), jaasOptions.get("clientId"));
        this.clientSecret = firstNonNull(getString(configs, SASL_OAUTHBEARER_CLIENT_CREDENTIALS_CLIENT_SECRET), jaasOptions.get("clientSecret"));
        this.scope = firstNonNull(getString(configs, SASL_OAUTHBEARER_SCOPE), jaasOptions.get("scope"));

        this.requestTimeout = getOrDefault(configs.get(SASL_LOGIN_READ_TIMEOUT_MS), DEFAULT_READ_TIMEOUT);

        Duration connectTimeout = getOrDefault(configs.get(SASL_LOGIN_CONNECT_TIMEOUT_MS), DEFAULT_CONNECT_TIMEOUT);
        this.httpClient = HttpClient.newBuilder().connectTimeout(connectTimeout).build();

        this.retryPolicy = new RetryPolicy(
            getOrDefault(configs.get(SASL_LOGIN_RETRY_BACKOFF_MS), DEFAULT_INITIAL_BACKOFF),
            getOrDefault(configs.get(SASL_LOGIN_RETRY_BACKOFF_MAX_MS), DEFAULT_MAX_BACKOFF));
    }

    @Override
    public String retrieve() throws JwtRetrieverException {
        try {
            return fetchWithRetry().value();

        } catch (IOException e) {
            throw new JwtRetrieverException(e);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new JwtRetrieverException("Interrupted while retrieving token.", e);
        }
    }

    /* ------------------------------------------------------------------------ */

    private Token fetchWithRetry() throws IOException, InterruptedException {
        long backoffMs = Math.max(1, retryPolicy.initialBackoff().toMillis());
        long remainingMs = retryPolicy.maxBackoff().toMillis();

        while (true) {
            try {
                return fetch();

            } catch (RetryableTokenException e) {
                if (backoffMs > remainingMs) {
                    throw e;
                }
                log.warn("OAuth token request failed, retrying in {} ms. Reason : {}", backoffMs, e.getMessage());
                Thread.sleep(backoffMs);
                remainingMs -= backoffMs;
                backoffMs *= 2;
            }
        }
    }

    private Token fetch() throws IOException, InterruptedException {

        HttpRequest request = HttpRequest.newBuilder()
            .uri(URI.create(tokenEndpointUrl))
            .timeout(requestTimeout)
            .header("Accept", "application/json")
            .header("Content-Type", "application/x-www-form-urlencoded")
            .header("Cache-Control", "no-cache")
            .POST(HttpRequest.BodyPublishers.ofString(body(), UTF_8))
            .build();

        HttpResponse<String> response;
        try {
            response = httpClient.send(request, HttpResponse.BodyHandlers.ofString(UTF_8));

        } catch (IOException e) {
            throw new RetryableTokenException(
                String.format("OAuth token endpoint %s is unreachable:", tokenEndpointUrl), e);
        }
        int status = response.statusCode();

        if (status != 200) {
            String message = String.format(
                "OAuth token endpoint %s returned HTTP %s with body: %s", tokenEndpointUrl, status, response.body());

            throw status == 429 || status >= 500
                ? new RetryableTokenException(message, null)
                : new IOException(message);
        }
        return parse(response.body());
    }

    private static Token parse(String responseBody) throws IOException {
        JsonNode json = MAPPER.readTree(responseBody);

        String accessToken = json.path("access_token").asString(null);

        if (isBlank(accessToken)) {
            throw new IOException("Token endpoint response does not contain an access_token.");
        }
        return new Token(accessToken.trim(), inferTokenExpiry(json, accessToken));
    }

    private String body() {
        StringBuilder body = new StringBuilder("grant_type=client_credentials")
            .append("&client_id=").append(urlEncode(clientId))
            .append("&client_secret=").append(urlEncode(clientSecret));
        if (scope != null) {
            body.append("&scope=").append(urlEncode(scope));
        }
        return body.toString();
    }

    /**
     * Infers token expiry from the token endpoint response, or from token {@code exp} claim.
     * If neither is available, a default lifetime of 1 minute is used.
     */
    private static Instant inferTokenExpiry(JsonNode json, String accessToken) {
        Instant expiresAt;
        Instant now = Instant.now();

        if (json.hasNonNull("expires_in") && json.get("expires_in").asLong() > 0) {
            expiresAt = now.plusSeconds(json.get("expires_in").asLong());
        } else {
            expiresAt = fromClaim(accessToken);
            if (expiresAt == null) {
                expiresAt = now.plus(DEFAULT_LIFETIME);
            }
        }
        return expiresAt;
    }

    private static Instant fromClaim(String accessToken) {
        JsonNode claims = getClaims(accessToken);
        return claims.hasNonNull("exp") ? Instant.ofEpochSecond(claims.get("exp").asLong()) : null;
    }

    private static JsonNode getClaims(String accessToken) {
        String[] parts = accessToken.split("\\.");
        if (parts.length != 3) {
            throw new IllegalArgumentException("Access token contains a number of parts different than 3.");
        }
        try {
            // JWT payload.
            return MAPPER.readTree(Base64.getUrlDecoder().decode(parts[1]));

        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Error parsing token payload.", e);
        }
    }

    /* ------------------------------------------------------------------------ */

    private static Map<String, String> extractJaasOptions(List<AppConfigurationEntry> entries) {
        if (entries == null || entries.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, String> result = new HashMap<>();

        for (AppConfigurationEntry entry : entries) {
            for (Map.Entry<String, ?> e : entry.getOptions().entrySet()) {
                Object v = e.getValue();
                if (v != null) {
                    result.put(e.getKey(), asString(v));
                }
            }
        }
        return result;
    }

    private static String firstNonNull(Object primary, Object fallback) {
        String value = asString(primary);
        return value != null ? value : asString(fallback);
    }

    /**
     * Converts a config value (JAAS option or property) to string accounting for specific {@link Password} values.
     */
    private static String asString(Object value) {
        if (value instanceof Password password) {
            return password.value();
        }
        return value == null ? null : value.toString();
    }

    private static String getString(Map<String, ?> configs, String key) {
        Object v = configs.get(key);
        return v == null ? null : asString(v);
    }

    private static Duration getOrDefault(Object millis, Duration defaultValue) {
        return millis instanceof Number number ? Duration.ofMillis(number.longValue()) : defaultValue;
    }

    private static String urlEncode(String value) {
        return URLEncoder.encode(value, UTF_8);
    }

    /* ------------------------------------------------------------------------ */

    record Token(String value, Instant expiresAt) {}

    /**
     * Exponential backoff starting at {@code initialBackoff} and doubling, up to {@code maxBackoff}.
     *
     * <p> Same semantics as Kafka's {@code sasl.login.retry.backoff.*}.
     */
    record RetryPolicy(Duration initialBackoff, Duration maxBackoff) {}

    private static final class RetryableTokenException extends IOException {

        private RetryableTokenException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}