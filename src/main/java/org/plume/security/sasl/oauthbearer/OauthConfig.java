package org.plume.security.sasl.oauthbearer;

import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import org.plume.security.sasl.oauthbearer.validation.SaslPropertiesValidator;

import java.util.Map;

import static org.plume.security.sasl.oauthbearer.OauthClientAuthMethod.CLIENT_SECRET_BASIC;
import static org.plume.security.sasl.oauthbearer.OauthClientAuthMethod.CLIENT_SECRET_POST;

/**
 * Common configuration for a OAuth client credentials flow and a unique provider.
 *
 * <p> Assumes both Kafka and schema registry are configured with the same credentials and provider.
 *
 * <p> Note :
 *
 * <p> Other SASL properties from {@link org.apache.kafka.common.config.SaslConfigs SaslConfigs},
 * such as {@code sasl.oauthbearer.scope.claim.name}, {@code sasl.oauthbearer.sub.claim.name},
 * assertions, expected issuers... may be specified through a map.
 */
public record OauthConfig(
    @NonNull String tokenEndpointUrl,
    @NonNull String clientId,
    @NonNull String clientSecret,
    String scope,
    OauthClientAuthMethod clientAuthMethod,
    Map<String, String> additionalSaslProperties) {

    public OauthConfig {
        if (clientAuthMethod == null) {
            clientAuthMethod = CLIENT_SECRET_BASIC;
        }
        if (scope == null) {
            scope = "client_credentials";
        }
        if (additionalSaslProperties != null) {
            additionalSaslProperties = SaslPropertiesValidator.validate(additionalSaslProperties);
        }
    }

    public static OauthConfigBuilder with(String tokenEndpointUrl, String clientId, String clientSecret) {
        return new OauthConfigBuilder(tokenEndpointUrl, clientId, clientSecret);
    }

    public boolean isClientSecretPost() {
        return clientAuthMethod == CLIENT_SECRET_POST;
    }

    /* ------------------------------------------------------------------------ */

    /**
     * Restricted builder for optional arguments.
     */
    @RequiredArgsConstructor
    public static class OauthConfigBuilder {

        private final String tokenEndpointUrl;
        private final String clientId;
        private final String clientSecret;

        private String scope;
        private OauthClientAuthMethod clientAuthMethod;
        private Map<String, String> additionalSaslProperties;


        public OauthConfigBuilder scope(String scope) {
            this.scope = scope;
            return this;
        }

        public OauthConfigBuilder withClientAuthMethod(OauthClientAuthMethod clientAuthMethod) {
            this.clientAuthMethod = clientAuthMethod;
            return this;
        }

        public OauthConfigBuilder additionalSaslProperties(Map<String, String> additionalSaslProperties) {
            this.additionalSaslProperties = additionalSaslProperties;
            return this;
        }

        public OauthConfig build() {
            return new OauthConfig(tokenEndpointUrl, clientId, clientSecret, scope,
                clientAuthMethod, additionalSaslProperties
            );
        }
    }
}