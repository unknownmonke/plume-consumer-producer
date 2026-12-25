package org.plume.security.sasl.oauthbearer.validation;

import java.util.Map;

/**
 * Validates that additional OAuth configuration properties keys are valid SASL configuration properties,
 * and that values are not null.
 */
public final class SaslPropertiesValidator {

    public static Map<String, String> validate(Map<String, String> properties) {
        if (properties == null) {
            return null;
        }
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();

            if (!key.startsWith("sasl.")) {
                throw new IllegalArgumentException(String.format("Invalid SASL configuration property: %s", key));
            }
            if (value == null) {
                throw new IllegalArgumentException(String.format("SASL configuration property value must not be null: %s", key));
            }
        }
        return properties;
    }
}
