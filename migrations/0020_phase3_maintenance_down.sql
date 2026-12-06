DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM maintenances)
       OR EXISTS (SELECT 1 FROM maintenance_participants)
       OR EXISTS (SELECT 1 FROM maintenance_schedule_changes)
       OR EXISTS (SELECT 1 FROM maintenance_handovers)
       OR EXISTS (SELECT 1 FROM maintenance_events)
       OR EXISTS (SELECT 1 FROM maintenance_handover_events)
       OR EXISTS (SELECT 1 FROM maintenance_conflicts)
       OR EXISTS (
            SELECT 1 FROM protection_request_owners WHERE owner_kind='maintenance'
       ) THEN
        RAISE EXCEPTION 'Refusing Maintenance rollback: Maintenance records, owner Requests, or history exist'
            USING ERRCODE = '55000';
    END IF;
END;
$$;

DROP TRIGGER protection_request_owners_maintenance_validate ON protection_request_owners;
DROP FUNCTION maintenance_validate_protection_owner();
ALTER TABLE protection_request_owners DROP CONSTRAINT protection_request_owners_maintenance_resource_fk;
DROP INDEX protection_request_owners_one_maintenance_request_idx;

DROP TRIGGER work_plans_maintenance_close_guard ON work_plans;
DROP FUNCTION maintenance_guard_work_plan_close();
DROP TRIGGER maintenance_conflicts_guard_update ON maintenance_conflicts;
DROP FUNCTION maintenance_guard_conflict_update();
DROP TRIGGER maintenance_handover_events_append_only ON maintenance_handover_events;
DROP TRIGGER maintenance_events_append_only ON maintenance_events;
DROP TRIGGER maintenance_schedule_changes_append_only ON maintenance_schedule_changes;
DROP FUNCTION maintenance_guard_history_mutation();
DROP TRIGGER maintenance_handovers_guard_update ON maintenance_handovers;
DROP FUNCTION maintenance_guard_handover_update();
DROP TRIGGER maintenance_participants_history_guard ON maintenance_participants;
DROP FUNCTION maintenance_guard_participant_history();
DROP TRIGGER maintenances_no_delete ON maintenances;
DROP TRIGGER maintenances_guard_update ON maintenances;
DROP FUNCTION maintenance_reject_delete();
DROP FUNCTION maintenance_guard_schedule_and_state();
DROP TRIGGER maintenance_participants_assignment_guard ON maintenance_participants;
DROP FUNCTION maintenance_validate_participant_assignment();
DROP TRIGGER maintenance_assignments_responsible_check ON work_plan_assignments;
DROP TRIGGER maintenances_responsible_assignment_check ON maintenances;
DROP FUNCTION maintenance_validate_responsible_assignment();

DROP TABLE maintenance_conflicts;
DROP TABLE maintenance_handover_events;
DROP TABLE maintenance_events;
DROP TABLE maintenance_handovers;
DROP TABLE maintenance_schedule_changes;
DROP TABLE maintenance_participants;
DROP TABLE maintenances;

ALTER TABLE work_plan_events DROP CONSTRAINT work_plan_events_object_kind_valid;
ALTER TABLE work_plan_events ADD CONSTRAINT work_plan_events_object_kind_valid
    CHECK (object_kind IN (
        'work_plan', 'assignment', 'target', 'task', 'attempt', 'evidence',
        'progress', 'protection_request'
    ));
