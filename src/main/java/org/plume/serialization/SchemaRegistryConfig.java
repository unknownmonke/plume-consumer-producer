package org.plume.serialization;

public record SchemaRegistryConfig(
    String url,
    String username,
    String password,
    SchemaType schemaType,
    String subjectNameStrategy) {

    public SchemaRegistryConfig(String url, String username, String password, SchemaType schemaType) {
        this(url, username, password, schemaType, null);
    }

    public String getUserInfo() {
        return username + ":" + password;
    }
}