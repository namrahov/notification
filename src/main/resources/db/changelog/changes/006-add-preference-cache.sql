--liquibase formatted sql
--changeset notification:007-preference-cache-schema
CREATE SEQUENCE notification_preference_revision_seq AS BIGINT;
ALTER TABLE notification_preferences ADD COLUMN revision BIGINT NOT NULL DEFAULT 0;

CREATE TABLE notification_preference_invalidations (
    revision BIGINT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    notification_type VARCHAR(40) NOT NULL,
    channel VARCHAR(20) NOT NULL,
    available_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_notification_preference_invalidations_due
    ON notification_preference_invalidations (available_at, revision);

--changeset notification:008-assign-preference-revision splitStatements:false
CREATE FUNCTION assign_notification_preference_revision() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    NEW.revision := nextval('notification_preference_revision_seq');
    RETURN NEW;
END;
$$;

--changeset notification:009-record-preference-invalidation splitStatements:false
CREATE FUNCTION record_notification_preference_invalidation() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    remove_old_key BOOLEAN := FALSE;
BEGIN
    IF TG_OP = 'DELETE' THEN
        remove_old_key := TRUE;
    ELSIF TG_OP = 'UPDATE' THEN
        remove_old_key := (OLD.user_id, OLD.notification_type, OLD.channel) IS DISTINCT FROM
            (NEW.user_id, NEW.notification_type, NEW.channel);
    END IF;

    IF remove_old_key THEN
        INSERT INTO notification_preference_invalidations (revision, user_id, notification_type, channel)
        VALUES (nextval('notification_preference_revision_seq'), OLD.user_id, OLD.notification_type, OLD.channel);
    END IF;

    IF TG_OP <> 'DELETE' THEN
        INSERT INTO notification_preference_invalidations (revision, user_id, notification_type, channel)
        VALUES (NEW.revision, NEW.user_id, NEW.notification_type, NEW.channel);
    END IF;
    RETURN NULL;
END;
$$;

--changeset notification:010-preference-cache-triggers
CREATE TRIGGER notification_preference_assign_revision
    BEFORE INSERT OR UPDATE ON notification_preferences
    FOR EACH ROW EXECUTE FUNCTION assign_notification_preference_revision();

CREATE TRIGGER notification_preference_record_invalidation
    AFTER INSERT OR UPDATE OR DELETE ON notification_preferences
    FOR EACH ROW EXECUTE FUNCTION record_notification_preference_invalidation();
