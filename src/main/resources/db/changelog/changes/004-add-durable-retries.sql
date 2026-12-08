--liquibase formatted sql
--changeset notification:005-durable-retries
ALTER TABLE notification_deliveries DROP CONSTRAINT notification_deliveries_status_check;
ALTER TABLE notification_deliveries ADD CONSTRAINT notification_deliveries_status_check CHECK (status IN (
    'PENDING', 'PROCESSING', 'ACCEPTED', 'DELIVERED', 'UNKNOWN', 'SUPPRESSED', 'FAILED', 'BOUNCED', 'RETRY_PENDING'
));

ALTER TABLE notification_deliveries
    ADD COLUMN next_attempt_at TIMESTAMPTZ,
    ADD COLUMN retry_count INT NOT NULL DEFAULT 0,
    ADD COLUMN dispatch_token UUID,
    ADD COLUMN dispatch_after TIMESTAMPTZ,
    ADD COLUMN failure_reason VARCHAR(40);

ALTER TABLE notification_attempts DROP CONSTRAINT notification_attempts_status_check;
ALTER TABLE notification_attempts ADD CONSTRAINT notification_attempts_status_check
    CHECK (status IN ('PROCESSING', 'UNKNOWN', 'ACCEPTED', 'RATE_LIMITED', 'REJECTED'));

CREATE INDEX idx_notification_deliveries_dispatch_after ON notification_deliveries (dispatch_after, id)
    WHERE dispatch_after IS NOT NULL;

DROP INDEX idx_notification_deliveries_pending_age;
CREATE INDEX idx_notification_deliveries_pending_age ON notification_deliveries (channel, created_at)
    WHERE status IN ('PENDING', 'PROCESSING', 'UNKNOWN', 'RETRY_PENDING');
