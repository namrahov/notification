--liquibase formatted sql
--changeset notification:006-provider-failover
ALTER TABLE notification_deliveries ADD COLUMN active_provider_id VARCHAR(40);

ALTER TABLE notification_attempts DROP CONSTRAINT notification_attempts_status_check;
ALTER TABLE notification_attempts ADD CONSTRAINT notification_attempts_status_check
    CHECK (status IN ('PROCESSING', 'UNKNOWN', 'ACCEPTED', 'RATE_LIMITED', 'REJECTED', 'NOT_ACCEPTED'));

ALTER TABLE simulated_provider_acceptances RENAME TO simulated_provider_requests;
ALTER TABLE simulated_provider_requests
    ADD COLUMN outcome VARCHAR(24) NOT NULL DEFAULT 'ACCEPTED',
    ALTER COLUMN provider_message_id DROP NOT NULL;
ALTER TABLE simulated_provider_requests ADD CONSTRAINT simulated_provider_requests_outcome_check CHECK (
    (outcome = 'ACCEPTED' AND provider_message_id IS NOT NULL)
    OR (outcome = 'NOT_ACCEPTED' AND provider_message_id IS NULL)
);
