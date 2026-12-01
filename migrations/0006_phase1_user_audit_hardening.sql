-- Add account disablement and preserve audit references after resource deletion.
-- This is a follow-up migration rather than an edit to 0004 so existing
-- installations that already recorded 0004 receive the schema changes too.

ALTER TABLE local_users
    ADD COLUMN disabled_at timestamptz;

ALTER TABLE audit_events
    DROP CONSTRAINT audit_events_resource_same_tenant_fk;
