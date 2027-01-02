//! The columns of the catalogue relations whose types PostgreSQL has and this
//! engine keeps as `bigint` or `text`.
//!
//! A column is written with a letter for its type: `o` for `oid`, `n` for
//! `name`, `c` for `"char"`, and `O`, `N` and `C` for their arrays; `p` for
//! `regproc`; `v` for `character varying` and `y` for `character varying(3)`,
//! which `information_schema` has. The rest have the type `catalog_views` gives
//! them. As PostgreSQL 18's `pg_attribute` says it.

/// The type a column's letter stands for, with its modifier.
fn lettered(letter: &str) -> Option<(i32, i32)> {
    Some(match letter {
        "o" => (26, -1),
        "n" => (19, -1),
        "c" => (18, -1),
        "p" => (24, -1),
        "O" => (1028, -1),
        "N" => (1003, -1),
        "C" => (1002, -1),
        "v" => (1043, -1),
        "y" => (1043, 7),
        _ => return None,
    })
}

fn listed(list: &'static [(&'static str, &'static str)], relation: &str) -> Option<impl Iterator<Item = (&'static str, Option<(i32, i32)>)>> {
    let (_, columns) = list.iter().find(|(name, _)| *name == relation)?;
    Some(columns.split_ascii_whitespace().map(|column| match column.split_once(':') {
        Some((name, letter)) => (name, lettered(letter)),
        None => (column, None),
    }))
}

/// The type of the column `column` of `relation`, where it is one of these.
pub(super) fn type_of(relation: &str, column: &str) -> Option<(i32, i32)> {
    listed(CATALOGUE, relation)?.find(|(name, _)| *name == column)?.1
}

/// Every column of `relation`, one that a session's values answer
/// (`session_values`), in order.
pub(super) fn of_session(relation: &str) -> Option<Vec<(&'static str, Option<(i32, i32)>)>> {
    Some(listed(SESSION, relation)?.collect())
}

/// All the columns of the relations written out of a session's values.
#[rustfmt::skip]
const SESSION: &[(&str, &str)] = &[
    (
        "pg_locks",
        "locktype database:o relation:o page tuple virtualxid transactionid classid:o objid:o objsubid \
         virtualtransaction pid mode granted fastpath waitstart",
    ),
    (
        "pg_stat_activity",
        "datid:o datname:n pid leader_pid usesysid:o usename:n application_name client_addr client_hostname \
         client_port backend_start xact_start query_start state_change wait_event_type wait_event state \
         backend_xid backend_xmin query_id query backend_type",
    ),
    (
        "pg_stat_database",
        "datid:o datname:n numbackends xact_commit xact_rollback blks_read blks_hit tup_returned tup_fetched \
         tup_inserted tup_updated tup_deleted conflicts temp_files temp_bytes deadlocks checksum_failures \
         checksum_last_failure blk_read_time blk_write_time session_time active_time idle_in_transaction_time \
         sessions sessions_abandoned sessions_fatal sessions_killed stats_reset",
    ),
    (
        "pg_stat_replication",
        "pid usesysid:o usename:n application_name client_addr client_hostname client_port backend_start \
         backend_xmin state sent_lsn write_lsn flush_lsn replay_lsn write_lag flush_lag replay_lag \
         sync_priority sync_state reply_time",
    ),
];

/// The columns of the others that have one of these types.
#[rustfmt::skip]
const CATALOGUE: &[(&str, &str)] = &[
    (
        "information_schema.check_constraints",
        "constraint_catalog:n constraint_schema:n constraint_name:n check_clause:v",
    ),
    (
        "information_schema.column_privileges",
        "grantor:n grantee:n table_catalog:n table_schema:n table_name:n column_name:n privilege_type:v \
         is_grantable:y",
    ),
    (
        "information_schema.columns",
        "table_catalog:n table_schema:n table_name:n column_name:n is_nullable:y data_type:v udt_name:n \
         column_default:v is_identity:y identity_generation:v is_generated:v generation_expression:v \
         is_updatable:y udt_catalog:n udt_schema:n character_set_catalog:n character_set_schema:n \
         character_set_name:n collation_catalog:n collation_schema:n collation_name:n domain_catalog:n \
         domain_schema:n domain_name:n dtd_identifier:n interval_type:v scope_catalog:n scope_schema:n \
         scope_name:n is_self_referencing:y identity_start:v identity_increment:v identity_maximum:v \
         identity_minimum:v identity_cycle:y",
    ),
    (
        "information_schema.constraint_column_usage",
        "table_catalog:n table_schema:n table_name:n column_name:n constraint_catalog:n constraint_schema:n \
         constraint_name:n",
    ),
    (
        "information_schema.domain_constraints",
        "constraint_catalog:n constraint_schema:n constraint_name:n domain_catalog:n domain_schema:n \
         domain_name:n is_deferrable:y initially_deferred:y",
    ),
    (
        "information_schema.domains",
        "domain_catalog:n domain_schema:n domain_name:n data_type:v character_set_catalog:n \
         character_set_schema:n character_set_name:n collation_catalog:n collation_schema:n collation_name:n \
         interval_type:v domain_default:v udt_catalog:n udt_schema:n udt_name:n scope_catalog:n \
         scope_schema:n scope_name:n dtd_identifier:n",
    ),
    (
        "information_schema.key_column_usage",
        "constraint_catalog:n constraint_schema:n constraint_name:n table_catalog:n table_schema:n \
         table_name:n column_name:n",
    ),
    (
        "information_schema.parameters",
        "specific_catalog:n specific_schema:n specific_name:n parameter_mode:v is_result:y as_locator:y \
         parameter_name:n data_type:v character_set_catalog:n character_set_schema:n character_set_name:n \
         collation_catalog:n collation_schema:n collation_name:n interval_type:v udt_catalog:n udt_schema:n \
         udt_name:n scope_catalog:n scope_schema:n scope_name:n dtd_identifier:n parameter_default:v",
    ),
    (
        "information_schema.referential_constraints",
        "constraint_catalog:n constraint_schema:n constraint_name:n unique_constraint_catalog:n \
         unique_constraint_schema:n unique_constraint_name:n match_option:v update_rule:v delete_rule:v",
    ),
    (
        "information_schema.role_column_grants",
        "grantor:n grantee:n table_catalog:n table_schema:n table_name:n column_name:n privilege_type:v \
         is_grantable:y",
    ),
    (
        "information_schema.role_table_grants",
        "grantor:n grantee:n table_catalog:n table_schema:n table_name:n privilege_type:v is_grantable:y \
         with_hierarchy:y",
    ),
    (
        "information_schema.routine_privileges",
        "grantor:n grantee:n specific_catalog:n specific_schema:n specific_name:n routine_catalog:n \
         routine_schema:n routine_name:n privilege_type:v is_grantable:y",
    ),
    (
        "information_schema.routines",
        "specific_catalog:n specific_schema:n specific_name:n routine_catalog:n routine_schema:n \
         routine_name:n routine_type:v module_catalog:n module_schema:n module_name:n udt_catalog:n \
         udt_schema:n udt_name:n data_type:v character_set_catalog:n character_set_schema:n \
         character_set_name:n collation_catalog:n collation_schema:n collation_name:n interval_type:v \
         type_udt_catalog:n type_udt_schema:n type_udt_name:n scope_catalog:n scope_schema:n scope_name:n \
         dtd_identifier:n routine_body:v routine_definition:v external_name:v external_language:v \
         parameter_style:v is_deterministic:y sql_data_access:v is_null_call:y sql_path:v \
         schema_level_routine:y is_user_defined_cast:y is_implicitly_invocable:y security_type:v \
         to_sql_specific_catalog:n to_sql_specific_schema:n to_sql_specific_name:n as_locator:y \
         new_savepoint_level:y is_udt_dependent:y result_cast_from_data_type:v result_cast_as_locator:y \
         result_cast_char_set_catalog:n result_cast_char_set_schema:n result_cast_char_set_name:n \
         result_cast_collation_catalog:n result_cast_collation_schema:n result_cast_collation_name:n \
         result_cast_interval_type:v result_cast_type_udt_catalog:n result_cast_type_udt_schema:n \
         result_cast_type_udt_name:n result_cast_scope_catalog:n result_cast_scope_schema:n \
         result_cast_scope_name:n result_cast_dtd_identifier:n",
    ),
    (
        "information_schema.schemata",
        "catalog_name:n schema_name:n schema_owner:n default_character_set_catalog:n \
         default_character_set_schema:n default_character_set_name:n sql_path:v",
    ),
    (
        "information_schema.sequences",
        "sequence_catalog:n sequence_schema:n sequence_name:n data_type:v start_value:v minimum_value:v \
         maximum_value:v increment:v cycle_option:y",
    ),
    (
        "information_schema.table_constraints",
        "constraint_catalog:n constraint_schema:n constraint_name:n table_catalog:n table_schema:n \
         table_name:n constraint_type:v is_deferrable:y initially_deferred:y enforced:y nulls_distinct:y",
    ),
    (
        "information_schema.table_privileges",
        "grantor:n grantee:n table_catalog:n table_schema:n table_name:n privilege_type:v is_grantable:y \
         with_hierarchy:y",
    ),
    (
        "information_schema.tables",
        "table_catalog:n table_schema:n table_name:n table_type:v self_referencing_column_name:n \
         reference_generation:v user_defined_type_catalog:n user_defined_type_schema:n \
         user_defined_type_name:n is_insertable_into:y is_typed:y commit_action:v",
    ),
    (
        "information_schema.triggered_update_columns",
        "trigger_catalog:n trigger_schema:n trigger_name:n event_object_catalog:n event_object_schema:n \
         event_object_table:n event_object_column:n",
    ),
    (
        "information_schema.triggers",
        "trigger_catalog:n trigger_schema:n trigger_name:n event_manipulation:v event_object_catalog:n \
         event_object_schema:n event_object_table:n action_condition:v action_statement:v \
         action_orientation:v action_timing:v action_reference_old_table:n action_reference_new_table:n \
         action_reference_old_row:n action_reference_new_row:n",
    ),
    (
        "information_schema.usage_privileges",
        "grantor:n grantee:n object_catalog:n object_schema:n object_name:n object_type:v privilege_type:v \
         is_grantable:y",
    ),
    (
        "information_schema.view_table_usage",
        "view_catalog:n view_schema:n view_name:n table_catalog:n table_schema:n table_name:n",
    ),
    (
        "information_schema.views",
        "table_catalog:n table_schema:n table_name:n view_definition:v check_option:v is_updatable:y \
         is_insertable_into:y is_trigger_updatable:y is_trigger_deletable:y is_trigger_insertable_into:y",
    ),
    (
        "pg_aggregate",
        "aggkind:c aggtransfn:p aggfinalfn:p aggcombinefn:p aggserialfn:p aggdeserialfn:p aggmtransfn:p \
         aggminvtransfn:p aggmfinalfn:p aggfinalmodify:c aggmfinalmodify:c aggsortop:o aggtranstype:o aggmtranstype:o",
    ),
    ("pg_am", "oid:o amname:n amhandler:p amtype:c"),
    (
        "pg_amop",
        "oid:o amopfamily:o amoplefttype:o amoprighttype:o amoppurpose:c amopopr:o amopmethod:o \
         amopsortfamily:o",
    ),
    ("pg_amproc", "oid:o amprocfamily:o amproclefttype:o amprocrighttype:o amproc:p"),
    ("pg_attrdef", "oid:o adrelid:o"),
    (
        "pg_attribute",
        "attrelid:o attname:n atttypid:o attidentity:c attgenerated:c attcollation:o attstorage:c \
         attcompression:c attalign:c",
    ),
    ("pg_auth_members", "oid:o roleid:o member:o grantor:o"),
    ("pg_authid", "oid:o rolname:n"),
    ("pg_available_extension_versions", "name:n schema:n requires:N"),
    ("pg_available_extensions", "name:n"),
    ("pg_cast", "oid:o castsource:o casttarget:o castfunc:o castcontext:c castmethod:c"),
    (
        "pg_class",
        "oid:o relname:n relnamespace:o relkind:c reltype:o reloftype:o relowner:o relam:o reltoastrelid:o \
         reltablespace:o relpersistence:c relreplident:c relfilenode:o relrewrite:o",
    ),
    ("pg_collation", "oid:o collname:n collnamespace:o collowner:o collprovider:c"),
    (
        "pg_constraint",
        "oid:o conname:n connamespace:o contype:c conrelid:o contypid:o conindid:o conparentid:o confrelid:o \
         confupdtype:c confdeltype:c confmatchtype:c conpfeqop:O conppeqop:O conffeqop:O conexclop:O",
    ),
    ("pg_conversion", "oid:o conname:n connamespace:o conowner:o conproc:p"),
    ("pg_database", "oid:o datname:n datdba:o datlocprovider:c dattablespace:o"),
    ("pg_db_role_setting", "setdatabase:o setrole:o"),
    ("pg_default_acl", "oid:o defaclrole:o defaclnamespace:o defaclobjtype:c"),
    ("pg_depend", "classid:o objid:o refclassid:o refobjid:o deptype:c"),
    ("pg_description", "objoid:o classoid:o"),
    ("pg_enum", "oid:o enumtypid:o enumlabel:n"),
    ("pg_event_trigger", "oid:o evtname:n evtevent:n evtowner:o evtfoid:o evtenabled:c"),
    ("pg_extension", "oid:o extname:n extowner:o extnamespace:o extconfig:O"),
    ("pg_foreign_data_wrapper", "oid:o fdwname:n fdwowner:o fdwhandler:o fdwvalidator:o"),
    ("pg_foreign_server", "oid:o srvname:n srvowner:o srvfdw:o"),
    ("pg_foreign_table", "ftrelid:o ftserver:o"),
    ("pg_index", "indexrelid:o indrelid:o"),
    ("pg_indexes", "schemaname:n tablename:n indexname:n tablespace:n"),
    ("pg_inherits", "inhrelid:o inhparent:o"),
    ("pg_init_privs", "objoid:o classoid:o privtype:c"),
    ("pg_language", "oid:o lanname:n lanowner:o lanplcallfoid:o laninline:o lanvalidator:o"),
    ("pg_largeobject", "loid:o"),
    ("pg_largeobject_metadata", "oid:o lomowner:o"),
    ("pg_matviews", "schemaname:n matviewname:n matviewowner:n tablespace:n"),
    ("pg_namespace", "oid:o nspname:n nspowner:o"),
    (
        "pg_opclass",
        "oid:o opcmethod:o opcname:n opcnamespace:o opcowner:o opcfamily:o opcintype:o opckeytype:o",
    ),
    (
        "pg_operator",
        "oid:o oprname:n oprnamespace:o oprowner:o oprkind:c oprleft:o oprright:o oprresult:o oprcom:o \
         oprnegate:o oprcode:p oprrest:p oprjoin:p",
    ),
    ("pg_opfamily", "oid:o opfmethod:o opfname:n opfnamespace:o opfowner:o"),
    ("pg_parameter_acl", "oid:o"),
    ("pg_partitioned_table", "partrelid:o partstrat:c partdefid:o"),
    ("pg_policies", "schemaname:n tablename:n policyname:n roles:N"),
    ("pg_policy", "oid:o polname:n polrelid:o polcmd:c polroles:O"),
    ("pg_prepared_xacts", "owner:n database:n"),
    (
        "pg_proc",
        "oid:o proname:n pronamespace:o proowner:o prolang:o prokind:c prorettype:o provolatile:c \
         provariadic:o prosupport:p proparallel:c proallargtypes:O proargmodes:C protrftypes:O",
    ),
    ("pg_publication", "oid:o pubname:n pubowner:o"),
    ("pg_publication_namespace", "oid:o pnpubid:o pnnspid:o"),
    ("pg_publication_rel", "oid:o prpubid:o prrelid:o"),
    ("pg_publication_tables", "pubname:n schemaname:n tablename:n"),
    ("pg_range", "rngtypid:o rngsubtype:o rngmultitypid:o rngcollation:o rngsubopc:o rngcanonical:p rngsubdiff:p"),
    ("pg_replication_origin", "roident:o"),
    ("pg_replication_slots", "slot_name:n plugin:n datoid:o database:n"),
    ("pg_rewrite", "oid:o rulename:n ev_class:o ev_type:c ev_enabled:c"),
    ("pg_roles", "rolname:n oid:o"),
    ("pg_rules", "schemaname:n tablename:n rulename:n"),
    ("pg_seclabel", "objoid:o classoid:o"),
    ("pg_seclabels", "objoid:o classoid:o objnamespace:o"),
    ("pg_sequence", "seqrelid:o seqtypid:o"),
    ("pg_sequences", "schemaname:n sequencename:n sequenceowner:n"),
    ("pg_shdepend", "dbid:o classid:o objid:o refclassid:o refobjid:o deptype:c"),
    ("pg_shdescription", "objoid:o classoid:o"),
    ("pg_shseclabel", "objoid:o classoid:o"),
    ("pg_stat_all_indexes", "relid:o indexrelid:o schemaname:n relname:n indexrelname:n"),
    ("pg_stat_subscription", "subid:o subname:n relid:o"),
    ("pg_stat_user_functions", "funcid:o schemaname:n funcname:n"),
    ("pg_stat_user_indexes", "relid:o indexrelid:o schemaname:n relname:n indexrelname:n"),
    ("pg_stat_user_tables", "relid:o schemaname:n relname:n"),
    ("pg_statio_all_indexes", "relid:o indexrelid:o schemaname:n relname:n indexrelname:n"),
    ("pg_statio_all_sequences", "relid:o schemaname:n relname:n"),
    ("pg_statio_all_tables", "relid:o schemaname:n relname:n"),
    ("pg_statio_user_indexes", "relid:o indexrelid:o schemaname:n relname:n indexrelname:n"),
    ("pg_statio_user_sequences", "relid:o schemaname:n relname:n"),
    ("pg_statio_user_tables", "relid:o schemaname:n relname:n"),
    (
        "pg_statistic",
        "starelid:o staop1:o staop2:o staop3:o staop4:o staop5:o stacoll1:o stacoll2:o stacoll3:o stacoll4:o \
         stacoll5:o",
    ),
    ("pg_statistic_ext", "oid:o stxrelid:o stxname:n stxnamespace:o stxowner:o stxkind:C"),
    ("pg_statistic_ext_data", "stxoid:o"),
    ("pg_stats", "schemaname:n tablename:n attname:n"),
    (
        "pg_stats_ext",
        "schemaname:n tablename:n statistics_schemaname:n statistics_name:n statistics_owner:n attnames:N \
         kinds:C",
    ),
    ("pg_subscription", "oid:o subdbid:o subname:n subowner:o substream:c subtwophasestate:c subslotname:n"),
    ("pg_subscription_rel", "srsubid:o srrelid:o srsubstate:c"),
    ("pg_tables", "schemaname:n tablename:n tableowner:n tablespace:n"),
    ("pg_tablespace", "oid:o spcname:n spcowner:o"),
    ("pg_transform", "oid:o trftype:o trflang:o trffromsql:p trftosql:p"),
    (
        "pg_trigger",
        "oid:o tgrelid:o tgparentid:o tgname:n tgfoid:o tgenabled:c tgconstraint:o tgconstrrelid:o \
         tgconstrindid:o tgoldtable:n tgnewtable:n",
    ),
    ("pg_ts_config", "oid:o cfgname:n cfgnamespace:o cfgowner:o cfgparser:o"),
    ("pg_ts_config_map", "mapcfg:o mapdict:o"),
    ("pg_ts_dict", "oid:o dictname:n dictnamespace:o dictowner:o dicttemplate:o"),
    (
        "pg_ts_parser",
        "oid:o prsname:n prsnamespace:o prsstart:p prstoken:p prsend:p prsheadline:p prslextype:p",
    ),
    ("pg_ts_template", "oid:o tmplname:n tmplnamespace:o tmplinit:p tmpllexize:p"),
    (
        "pg_type",
        "oid:o typname:n typnamespace:o typowner:o typtype:c typcategory:c typdelim:c typrelid:o typelem:o \
         typarray:o typinput:p typoutput:p typreceive:p typsend:p typmodin:p typmodout:p typanalyze:p typsubscript:p typalign:c \
         typstorage:c typbasetype:o typcollation:o",
    ),
    ("pg_user", "usename:n usesysid:o"),
    ("pg_user_mapping", "oid:o umuser:o umserver:o"),
    ("pg_user_mappings", "umid:o srvid:o srvname:n umuser:o usename:n"),
    ("pg_views", "schemaname:n viewname:n viewowner:n"),
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::rql::catalog_views;

    #[test]
    fn each_listed_column_is_one_the_catalogue_has() {
        for (relation, _) in CATALOGUE {
            let bare = relation.strip_prefix("information_schema.").unwrap_or(relation);
            let built = catalog_views::columns_of(bare).unwrap_or_else(|| panic!("{relation} is no relation"));
            for (column, ty) in listed(CATALOGUE, relation).unwrap() {
                assert!(ty.is_some(), "{relation}.{column}");
                let (_, own) = built.iter().find(|(name, _)| *name == column).unwrap_or_else(|| panic!("no {relation}.{column}"));
                assert!(super::super::accepted(own, ty.unwrap()).is_some(), "{relation}.{column} is {own:?}");
            }
        }
    }
}
