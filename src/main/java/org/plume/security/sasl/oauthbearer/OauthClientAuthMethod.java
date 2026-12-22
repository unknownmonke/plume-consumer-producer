package org.plume.security.sasl.oauthbearer;

/**
 * How client credentials are sent to the token endpoint.
 */
public enum OauthClientAuthMethod {

    /**
     * HTTP Basic {@code Authorization} header (Kafka / schema registry native behavior).
     */
    CLIENT_SECRET_BASIC,

    /**
     * {@code client_id} / {@code client_secret} form parameters in request body.
     */
    CLIENT_SECRET_POST,
}
