use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(include_str!("../../migrations/0007_network_model.sql"))
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(
                "DROP TRIGGER connections_validate ON connections;
                 DROP FUNCTION network_validate_connection();
                 DROP TRIGGER bridge_vlan_memberships_validate ON bridge_vlan_memberships;
                 DROP FUNCTION network_validate_bridge_vlan_membership();
                 DROP TRIGGER interface_l2_memberships_validate ON interface_l2_domain_memberships;
                 DROP FUNCTION network_validate_interface_l2_membership();
                 DROP TRIGGER vlans_validate_scope ON vlans;
                 DROP FUNCTION network_validate_vlan_scope();
                 DROP TRIGGER interface_port_bindings_validate ON interface_port_bindings;
                 DROP FUNCTION network_validate_interface_port_binding();
                 DROP TRIGGER interface_relations_validate ON interface_relations;
                 DROP FUNCTION network_validate_interface_relation();
                 DROP TRIGGER interface_relations_protect_bridge_membership ON interface_relations;
                 DROP FUNCTION network_protect_bridge_membership_relation();
                 DROP TRIGGER interfaces_validate_configuration ON interfaces;
                 DROP FUNCTION network_validate_interface_configuration();
                 DROP FUNCTION network_tenant_write_lock(uuid);
                 DROP TABLE connections;
                 DROP TABLE cables;
                 DROP TABLE bridge_vlan_memberships;
                 DROP TABLE interface_port_bindings;
                 DROP TABLE interface_relations;
                 DROP TABLE interface_l2_domain_memberships;
                 DROP TABLE l2_domain_vlans;
                 DROP TABLE vlans;
                 DROP TABLE ports;
                 DROP TABLE interfaces;
                 DROP TABLE l2_domains;
                 DROP TABLE vrfs;",
            )
            .await?;
        Ok(())
    }
}
