--liquibase formatted sql
--changeset notification:004-sms-priority
ALTER TABLE notification_deliveries ALTER COLUMN order_id DROP NOT NULL;
ALTER TABLE notification_deliveries ADD CONSTRAINT notification_deliveries_source_check CHECK (
    (notification_type = 'ORDER_CREATED' AND order_id IS NOT NULL)
    OR (notification_type IN ('OTP', 'MARKETING') AND channel = 'SMS' AND order_id IS NULL)
);
