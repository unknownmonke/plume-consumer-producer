package org.plume.security.sasl.oauthbearer;

import org.apache.kafka.common.security.oauthbearer.ClientCredentialsJwtRetriever;
import org.apache.kafka.common.security.oauthbearer.ClientJwtValidator;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler;
import org.plume.security.AbstractSecurity;
import org.plume.security.sasl.oauthbearer.validation.AllowedUrls;

import java.util.Properties;

import static org.apache.kafka.common.config.SaslConfigs.*;
import static org.apache.kafka.common.security.auth.SecurityProtocol.SASL_SSL;

/**
 * Holder class for {@code SASL_SSL} authentication protocol with {@code OAUTHBEARER} mechanism,
 * and its specific JAAS config. Credential grant only.
 *
 * <ul>
 *     <li> {@code SASL_SSL} - SASL authenticated, TLS-encrypted channel.
 *     <li> {@code OAUTHBEARER} - SASL authentication mechanism through OAuth credential grant.
 * </ul>
 *
 * <p> Token retrieval, validation and JAAS extensions are handled by Kafka's built-in {@link OAuthBearerLoginCallbackHandler}
 * ({@code sasl.login.callback.handler.class}), Kafka 3.1+.
 *
 * <p> Notes on token retrieval :
 *
 * <ul>
 *     <li> Specified with {@code sasl.oauthbearer.jwt.retriever.class}
 *     <li> Some identity providers reject client credentials in the request header (HTTP Basic authentication),
 *     and require them to be sent in the request body instead.
 *     <li> This can be controlled by specifying {@link OauthClientAuthMethod} ({@code client_secret_post}).
 *     <li> Kafka's built-in {@link ClientCredentialsJwtRetriever} retriever only supports HTTP Basic authentication.
 *     <li> A custom retriever ({@link CustomClientCredentialsJwtRetriever}) is provided to support sending client credentials in the request body.
 * </ul>
 *
 * <p> Older Kafka versions (< 4.0) also only support credential in JAAS options ({@code sasl.jaas.config}),
 * while newer versions hold separate configuration properties :
 *
 * <ul>
 *     <li> {@code sasl.oauthbearer.client.credentials.client.id}
 *     <li> {@code sasl.oauthbearer.client.credentials.client.secret}
 *     <li> {@code sasl.oauthbearer.scope}
 * </ul>
 *
 * <p> Both retriever implementations support both ways, preferring separate properties and falling back on JAAS options.
 */
public class OauthSecurity extends AbstractSecurity {

    private static final String JAAS_TEMPLATE =
        "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;";

    private final OauthConfig oauthConfig;
    private final String jaasConfig;


    public OauthSecurity(OauthConfig oauthConfig) {
        super(SASL_SSL);
        this.oauthConfig = oauthConfig;
        this.jaasConfig = JAAS_TEMPLATE;
    }

    public OauthSecurity(OauthConfig oauthConfig, String jaasConfig) {
        super(SASL_SSL);
        this.oauthConfig = oauthConfig;
        this.jaasConfig = jaasConfig;
    }


    @Override
    public Properties securityConfig() {
        Properties config = super.securityConfig();

        // Upserts token endpoint URL to allowed URLs system property as required by Kafka for basic auth.
        if (!oauthConfig.isClientSecretPost()) {
            AllowedUrls.allow(oauthConfig.tokenEndpointUrl());
        }
        config.put(SASL_MECHANISM, "OAUTHBEARER");
        config.put(SASL_OAUTHBEARER_TOKEN_ENDPOINT_URL, oauthConfig.tokenEndpointUrl());
        config.put(SASL_LOGIN_CALLBACK_HANDLER_CLASS, OAuthBearerLoginCallbackHandler.class.getName());
        config.put(SASL_OAUTHBEARER_JWT_RETRIEVER_CLASS, inferJwtRetriever());
        config.put(SASL_OAUTHBEARER_JWT_VALIDATOR_CLASS, ClientJwtValidator.class.getName());
        config.put(SASL_JAAS_CONFIG, jaasConfig);
        config.put(SASL_OAUTHBEARER_CLIENT_CREDENTIALS_CLIENT_ID, oauthConfig.clientId());
        config.put(SASL_OAUTHBEARER_CLIENT_CREDENTIALS_CLIENT_SECRET, oauthConfig.clientSecret());
        config.put(SASL_OAUTHBEARER_SCOPE, oauthConfig.scope());

        if (oauthConfig.additionalSaslProperties() != null) {
            config.putAll(oauthConfig.additionalSaslProperties());
        }
        return config;
    }

    private String inferJwtRetriever() {
        return oauthConfig.isClientSecretPost() ?
            CustomClientCredentialsJwtRetriever.class.getName() :
            ClientCredentialsJwtRetriever.class.getName();
    }
}
