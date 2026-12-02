DROP TRIGGER IF EXISTS l2_domains_cleanup_map_group_members ON l2_domains;
DROP TRIGGER IF EXISTS vlans_cleanup_map_group_members ON vlans;
DROP TRIGGER IF EXISTS resources_cleanup_map_group_members ON resources;
DROP TRIGGER IF EXISTS map_group_members_validate_target ON map_group_members;
DROP FUNCTION IF EXISTS map_group_members_cleanup_deleted_target();
DROP FUNCTION IF EXISTS map_group_members_validate_target();

DROP TRIGGER IF EXISTS port_links_validate ON port_links;
DROP FUNCTION IF EXISTS network_validate_port_link();
DROP TABLE IF EXISTS port_links;

DROP TRIGGER IF EXISTS racks_protect_capacity_reduction ON racks;
DROP FUNCTION IF EXISTS racks_protect_capacity_reduction();
DROP TRIGGER IF EXISTS resources_protect_rack_kind ON resources;
DROP FUNCTION IF EXISTS resources_protect_rack_kind();
DROP TRIGGER IF EXISTS racks_validate_resource_kind ON racks;
DROP FUNCTION IF EXISTS racks_validate_resource_kind();
DROP TRIGGER IF EXISTS rack_mounts_validate_placement ON rack_mounts;
DROP FUNCTION IF EXISTS rack_mounts_validate_placement();
DROP TABLE IF EXISTS rack_mounts;
DROP TABLE IF EXISTS racks;
