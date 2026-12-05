-- Refuse to destroy WorkPlan history during a normal migration rollback.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM work_plans LIMIT 1)
       OR EXISTS (SELECT 1 FROM work_plan_assignments LIMIT 1)
       OR EXISTS (SELECT 1 FROM work_plan_resource_targets LIMIT 1)
       OR EXISTS (SELECT 1 FROM work_plan_tasks LIMIT 1)
       OR EXISTS (SELECT 1 FROM work_plan_task_dependencies LIMIT 1)
       OR EXISTS (SELECT 1 FROM work_plan_task_attempts LIMIT 1)
       OR EXISTS (SELECT 1 FROM work_plan_task_resolutions LIMIT 1)
       OR EXISTS (SELECT 1 FROM work_plan_task_evidence LIMIT 1)
       OR EXISTS (SELECT 1 FROM work_plan_task_skip_requests LIMIT 1)
       OR EXISTS (SELECT 1 FROM work_plan_task_skip_decisions LIMIT 1)
       OR EXISTS (SELECT 1 FROM work_plan_completion_exceptions LIMIT 1)
       OR EXISTS (SELECT 1 FROM work_plan_progress_changes LIMIT 1)
       OR EXISTS (SELECT 1 FROM work_plan_events LIMIT 1) THEN
        RAISE EXCEPTION 'Refusing to roll back Phase 3.2-A: WorkPlan records or history exist; export and review the data before recovery.'
            USING ERRCODE = '55000';
    END IF;
END;
$$;

DROP TABLE work_plan_task_skip_decisions;
DROP TABLE work_plan_task_skip_requests;
DROP TABLE work_plan_completion_exceptions;
DROP TABLE work_plan_task_evidence;
DROP TABLE work_plan_task_resolutions;
DROP TABLE work_plan_task_attempts;
DROP TABLE work_plan_task_dependencies;
DROP TABLE work_plan_tasks;
DROP TABLE work_plan_resource_targets;
DROP TABLE work_plan_assignments;
DROP TABLE work_plan_progress_changes;
DROP TABLE work_plan_events;
DROP TABLE work_plans;

DROP FUNCTION workplans_guard_skip_request_update();
DROP FUNCTION workplans_apply_skip_decision();
DROP FUNCTION workplans_validate_skip_decision();
DROP FUNCTION workplans_validate_completion_exception();
DROP FUNCTION workplans_guard_task_attempt();
DROP FUNCTION workplans_validate_task_resolution();
DROP FUNCTION workplans_guard_task_update();
DROP FUNCTION workplans_reject_dependency_cycle();
DROP FUNCTION workplans_guard_assignment_history();
DROP FUNCTION workplans_validate_responsible_assignment();
DROP FUNCTION workplans_guard_work_plan_update();
DROP FUNCTION workplans_reject_aggregate_delete();
DROP FUNCTION workplans_reject_history_mutation();
