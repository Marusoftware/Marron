DROP TABLE operation_device_commands;
ALTER TABLE operation_plan_steps
    DROP CONSTRAINT operation_plan_steps_tenant_plan_step_resource_unique;
