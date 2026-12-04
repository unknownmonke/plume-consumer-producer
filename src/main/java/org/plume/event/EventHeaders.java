package org.plume.event;

public class EventHeaders {

    // General headers.
    public static final String KEY = "key";
    public static final String PARTITION = "partition";
    public static final String TOPIC = "topic";
    public static final String GROUP_ID = "groupId";
    public static final String IDEMPOTENCY_KEY = "idempotencyKey";

    // Event metadata.
    public static final String UUID = "uuid";
    public static final String CORRELATION_ID = "correlationId";
    public static final String PARENT_ID = "parentId";
    public static final String EVENT_NAME = "name";
    public static final String TIMESTAMP = "timestamp";
    public static final String TYPE = "type";
    public static final String SOURCE_APP = "source.app";
    public static final String SOURCE_DOMAIN = "source.domain";
    public static final String SOURCE_COMPONENT = "source.component";
    public static final String IDENTITY_IDENTIFIER = "identity.identifier";
    public static final String ADDITIONAL_PROPERTIES = "additionalProperties";
}
