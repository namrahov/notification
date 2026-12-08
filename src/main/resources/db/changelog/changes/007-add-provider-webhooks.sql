--liquibase formatted sql
--changeset notification:011-provider-webhooks
ALTER TABLE notification_deliveries DROP CONSTRAINT notification_deliveries_status_check;
ALTER TABLE notification_deliveries ADD CONSTRAINT notification_deliveries_status_check CHECK (status IN (
    'PENDING', 'PROCESSING', 'ACCEPTED', 'DELIVERED', 'UNKNOWN', 'SUPPRESSED', 'FAILED', 'BOUNCED',
    'RETRY_PENDING', 'COMPLAINED'
));

CREATE TABLE notification_provider_webhook_events (
    provider_id VARCHAR(40) NOT NULL,
    event_id VARCHAR(255) NOT NULL,
    provider_message_id VARCHAR(255) NOT NULL,
    event_type VARCHAR(24) NOT NULL CHECK (event_type IN ('ACCEPTED', 'DELIVERED', 'BOUNCED', 'COMPLAINED')),
    attempt_id UUID NOT NULL REFERENCES notification_attempts (id),
    received_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (provider_id, event_id)
);
