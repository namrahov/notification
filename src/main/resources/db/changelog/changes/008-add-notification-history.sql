--liquibase formatted sql
--changeset notification:012-history-tables
CREATE SCHEMA IF NOT EXISTS notification_archive;

CREATE TABLE notification_history (
    delivery_id UUID NOT NULL,
    user_id BIGINT NOT NULL,
    order_id BIGINT,
    channel VARCHAR(20) NOT NULL,
    notification_type VARCHAR(40) NOT NULL,
    status VARCHAR(24) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (created_at, delivery_id)
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_notification_history_user_cursor
    ON notification_history (user_id, created_at DESC, delivery_id DESC);

CREATE TABLE notification_history_default PARTITION OF notification_history DEFAULT;

CREATE TABLE notification_history_partition_days (
    partition_day DATE PRIMARY KEY,
    archived BOOLEAN NOT NULL DEFAULT FALSE
);

--changeset notification:013-history-create-partition splitStatements:false
CREATE FUNCTION notification_history_ensure_partition(p_day DATE) RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    partition_name TEXT := 'notification_history_' || to_char(p_day, 'YYYYMMDD');
    start_at TIMESTAMPTZ := p_day::timestamp AT TIME ZONE 'UTC';
    end_at TIMESTAMPTZ := (p_day + 1)::timestamp AT TIME ZONE 'UTC';
BEGIN
    IF EXISTS (SELECT 1 FROM notification_history_partition_days WHERE partition_day = p_day) THEN
        RETURN;
    END IF;

    LOCK TABLE ONLY notification_history IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT 1 FROM notification_history_partition_days WHERE partition_day = p_day) THEN
        RETURN;
    END IF;

    EXECUTE format('CREATE TABLE %I (LIKE notification_history INCLUDING CONSTRAINTS)', partition_name);
    EXECUTE format('WITH moved AS (DELETE FROM notification_history_default
        WHERE created_at >= $1 AND created_at < $2 RETURNING *) INSERT INTO %I SELECT * FROM moved', partition_name)
        USING start_at, end_at;
    EXECUTE format('ALTER TABLE notification_history ATTACH PARTITION %I FOR VALUES FROM (%L) TO (%L)',
        partition_name, start_at, end_at);
    INSERT INTO notification_history_partition_days (partition_day) VALUES (p_day);
END;
$$;

--changeset notification:014-history-archive-partition splitStatements:false
CREATE FUNCTION notification_history_archive_partition(p_day DATE) RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    partition_name TEXT := 'notification_history_' || to_char(p_day, 'YYYYMMDD');
BEGIN
    LOCK TABLE ONLY notification_history IN ACCESS EXCLUSIVE MODE;
    IF NOT EXISTS (SELECT 1 FROM notification_history_partition_days WHERE partition_day = p_day AND NOT archived) THEN
        RETURN;
    END IF;

    EXECUTE format('ALTER TABLE notification_history DETACH PARTITION %I', partition_name);
    EXECUTE format('ALTER TABLE %I SET SCHEMA notification_archive', partition_name);
    UPDATE notification_history_partition_days SET archived = TRUE WHERE partition_day = p_day;
END;
$$;

--changeset notification:015-history-target splitStatements:false
CREATE FUNCTION notification_history_target(p_created_at TIMESTAMPTZ) RETURNS TEXT LANGUAGE plpgsql AS $$
DECLARE
    day_utc DATE := (p_created_at AT TIME ZONE 'UTC')::date;
BEGIN
    IF EXISTS (SELECT 1 FROM notification_history_partition_days WHERE partition_day = day_utc AND archived) THEN
        RETURN format('%I.%I', 'notification_archive', 'notification_history_' || to_char(day_utc, 'YYYYMMDD'));
    END IF;
    RETURN format('%I.%I', current_schema(), 'notification_history');
END;
$$;

--changeset notification:016-history-projection-function splitStatements:false
CREATE FUNCTION project_notification_history() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    -- Serialize routing against partition detach so late callbacks update the archived copy.
    LOCK TABLE ONLY notification_history IN ROW EXCLUSIVE MODE;
    IF TG_OP = 'UPDATE' THEN
        IF (OLD.created_at, OLD.id) IS DISTINCT FROM (NEW.created_at, NEW.id) THEN
            EXECUTE format('DELETE FROM %s WHERE created_at = $1 AND delivery_id = $2',
                notification_history_target(OLD.created_at)) USING OLD.created_at, OLD.id;
        END IF;
    END IF;

    EXECUTE format('INSERT INTO %s
        (delivery_id, user_id, order_id, channel, notification_type, status, created_at, updated_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (created_at, delivery_id) DO UPDATE SET
            user_id = EXCLUDED.user_id, order_id = EXCLUDED.order_id, channel = EXCLUDED.channel,
            notification_type = EXCLUDED.notification_type, status = EXCLUDED.status, updated_at = EXCLUDED.updated_at',
        notification_history_target(NEW.created_at))
        USING NEW.id, NEW.user_id, NEW.order_id, NEW.channel, NEW.notification_type, NEW.status,
              NEW.created_at, NEW.updated_at;
    RETURN NULL;
END;
$$;

--changeset notification:017-history-projection-trigger
CREATE TRIGGER notification_history_project_delivery
    AFTER INSERT OR UPDATE OF id, user_id, order_id, channel, notification_type, status, created_at, updated_at
    ON notification_deliveries FOR EACH ROW EXECUTE FUNCTION project_notification_history();

--changeset notification:018-history-backfill-partitions splitStatements:false
DO $$
DECLARE
    day_utc DATE;
BEGIN
    FOR day_utc IN
        SELECT DISTINCT (created_at AT TIME ZONE 'UTC')::date FROM notification_deliveries
        UNION SELECT (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')::date
    LOOP
        PERFORM notification_history_ensure_partition(day_utc);
    END LOOP;
END;
$$;

--changeset notification:019-history-backfill
INSERT INTO notification_history (delivery_id, user_id, order_id, channel, notification_type, status, created_at, updated_at)
SELECT id, user_id, order_id, channel, notification_type, status, created_at, updated_at
FROM notification_deliveries
ON CONFLICT (created_at, delivery_id) DO NOTHING;
