--liquibase formatted sql
--changeset notification:001-deliveries
CREATE TABLE notification_preferences (
    user_id BIGINT NOT NULL,
    notification_type VARCHAR(40) NOT NULL,
    channel VARCHAR(20) NOT NULL CHECK (channel IN ('PUSH', 'EMAIL', 'SMS')),
    enabled BOOLEAN NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, notification_type, channel)
);

CREATE TABLE notification_deliveries (
    id UUID PRIMARY KEY,
    event_id UUID NOT NULL,
    order_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    channel VARCHAR(20) NOT NULL CHECK (channel IN ('PUSH', 'EMAIL', 'SMS')),
    notification_type VARCHAR(40) NOT NULL,
    status VARCHAR(24) NOT NULL CHECK (status IN (
        'PENDING', 'PROCESSING', 'ACCEPTED', 'DELIVERED', 'UNKNOWN', 'SUPPRESSED', 'FAILED', 'BOUNCED'
    )),
    attempt_count INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (event_id, user_id, channel)
);

CREATE TABLE notification_attempts (
    id UUID PRIMARY KEY,
    delivery_id UUID NOT NULL REFERENCES notification_deliveries (id),
    attempt_number INT NOT NULL,
    provider_id VARCHAR(40) NOT NULL,
    request_idempotency_key UUID NOT NULL,
    provider_message_id VARCHAR(255),
    status VARCHAR(24) NOT NULL CHECK (status IN ('PROCESSING', 'UNKNOWN', 'ACCEPTED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (delivery_id, attempt_number),
    UNIQUE (provider_id, provider_message_id)
);

--changeset notification:002-simulated-provider
CREATE TABLE simulated_provider_acceptances (
    provider_id VARCHAR(40) NOT NULL,
    request_idempotency_key UUID NOT NULL,
    provider_message_id UUID NOT NULL UNIQUE,
    accepted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (provider_id, request_idempotency_key)
);
