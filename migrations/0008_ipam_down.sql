DROP TRIGGER IF EXISTS multicast_group_members_validate ON multicast_group_members;
DROP FUNCTION IF EXISTS ipam_validate_multicast_member();
DROP TRIGGER IF EXISTS multicast_groups_validate ON multicast_groups;
DROP FUNCTION IF EXISTS ipam_validate_multicast_group();

DROP TRIGGER IF EXISTS anycast_group_members_validate ON anycast_group_members;
DROP FUNCTION IF EXISTS ipam_validate_anycast_member();
DROP TRIGGER IF EXISTS anycast_groups_validate ON anycast_groups;
DROP FUNCTION IF EXISTS ipam_validate_anycast_group();

DROP TRIGGER IF EXISTS vrrp_group_members_validate ON vrrp_group_members;
DROP FUNCTION IF EXISTS ipam_validate_vrrp_member();
DROP TRIGGER IF EXISTS vrrp_group_addresses_validate ON vrrp_group_addresses;
DROP FUNCTION IF EXISTS ipam_validate_vrrp_address();

DROP TRIGGER IF EXISTS ip_assignments_protect_interface_vrf ON interfaces;
DROP FUNCTION IF EXISTS ipam_protect_interface_vrf_update();
DROP TRIGGER IF EXISTS ip_assignments_protect_l2_membership ON interface_l2_domain_memberships;
DROP FUNCTION IF EXISTS ipam_protect_interface_l2_membership();
DROP TRIGGER IF EXISTS ip_prefixes_protect_assignments ON ip_prefixes;
DROP FUNCTION IF EXISTS ipam_protect_prefix_updates();
DROP TRIGGER IF EXISTS ip_assignments_validate ON ip_assignments;
DROP FUNCTION IF EXISTS ipam_validate_assignment();

DROP TABLE IF EXISTS multicast_group_members;
DROP TABLE IF EXISTS multicast_groups;
DROP TABLE IF EXISTS anycast_group_members;
DROP TABLE IF EXISTS anycast_groups;
DROP TABLE IF EXISTS vrrp_group_members;
DROP TABLE IF EXISTS vrrp_group_addresses;
DROP TABLE IF EXISTS vrrp_groups;
DROP TABLE IF EXISTS ip_assignments;
DROP TABLE IF EXISTS ip_addresses;
DROP TABLE IF EXISTS ip_prefixes;

DROP INDEX IF EXISTS vrfs_tenant_id_id_unique_idx;
