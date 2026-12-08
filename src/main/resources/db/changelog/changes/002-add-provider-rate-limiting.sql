--liquibase formatted sql
--changeset notification:003-provider-rate-limit
ALTER TABLE notification_attempts DROP CONSTRAINT notification_attempts_status_check;
ALTER TABLE notification_attempts ADD CONSTRAINT notification_attempts_status_check
    CHECK (status IN ('PROCESSING', 'UNKNOWN', 'ACCEPTED', 'RATE_LIMITED'));

CREATE INDEX idx_notification_deliveries_pending_age ON notification_deliveries (channel, created_at)
    WHERE status IN ('PENDING', 'PROCESSING', 'UNKNOWN');
