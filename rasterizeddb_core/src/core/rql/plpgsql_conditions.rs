//! The condition names of PL/pgSQL's `EXCEPTION WHEN`: which errors one takes,
//! and the refusal of one PostgreSQL does not know.

use crate::core::rql::triggers::{PlStmt, TURN};

/// PostgreSQL 18's condition names with their SQLSTATEs (`errcodes.txt`, its
/// errors only: a handler can name no warning). A name listed twice takes
/// either code.
const NAMES: &[(&str, &str)] = &[
    ("sql_statement_not_yet_complete", "03000"),
    ("connection_exception", "08000"),
    ("connection_does_not_exist", "08003"),
    ("connection_failure", "08006"),
    ("sqlclient_unable_to_establish_sqlconnection", "08001"),
    ("sqlserver_rejected_establishment_of_sqlconnection", "08004"),
    ("transaction_resolution_unknown", "08007"),
    ("protocol_violation", "08P01"),
    ("triggered_action_exception", "09000"),
    ("feature_not_supported", "0A000"),
    ("invalid_transaction_initiation", "0B000"),
    ("locator_exception", "0F000"),
    ("invalid_locator_specification", "0F001"),
    ("invalid_grantor", "0L000"),
    ("invalid_grant_operation", "0LP01"),
    ("invalid_role_specification", "0P000"),
    ("diagnostics_exception", "0Z000"),
    ("stacked_diagnostics_accessed_without_active_handler", "0Z002"),
    ("invalid_argument_for_xquery", "10608"),
    ("case_not_found", "20000"),
    ("cardinality_violation", "21000"),
    ("data_exception", "22000"),
    ("array_subscript_error", "2202E"),
    ("character_not_in_repertoire", "22021"),
    ("datetime_field_overflow", "22008"),
    ("division_by_zero", "22012"),
    ("error_in_assignment", "22005"),
    ("escape_character_conflict", "2200B"),
    ("indicator_overflow", "22022"),
    ("interval_field_overflow", "22015"),
    ("invalid_argument_for_logarithm", "2201E"),
    ("invalid_argument_for_ntile_function", "22014"),
    ("invalid_argument_for_nth_value_function", "22016"),
    ("invalid_argument_for_power_function", "2201F"),
    ("invalid_argument_for_width_bucket_function", "2201G"),
    ("invalid_character_value_for_cast", "22018"),
    ("invalid_datetime_format", "22007"),
    ("invalid_escape_character", "22019"),
    ("invalid_escape_octet", "2200D"),
    ("invalid_escape_sequence", "22025"),
    ("nonstandard_use_of_escape_character", "22P06"),
    ("invalid_indicator_parameter_value", "22010"),
    ("invalid_parameter_value", "22023"),
    ("invalid_preceding_or_following_size", "22013"),
    ("invalid_regular_expression", "2201B"),
    ("invalid_row_count_in_limit_clause", "2201W"),
    ("invalid_row_count_in_result_offset_clause", "2201X"),
    ("invalid_tablesample_argument", "2202H"),
    ("invalid_tablesample_repeat", "2202G"),
    ("invalid_time_zone_displacement_value", "22009"),
    ("invalid_use_of_escape_character", "2200C"),
    ("most_specific_type_mismatch", "2200G"),
    ("null_value_not_allowed", "22004"),
    ("null_value_no_indicator_parameter", "22002"),
    ("numeric_value_out_of_range", "22003"),
    ("sequence_generator_limit_exceeded", "2200H"),
    ("string_data_length_mismatch", "22026"),
    ("string_data_right_truncation", "22001"),
    ("substring_error", "22011"),
    ("trim_error", "22027"),
    ("unterminated_c_string", "22024"),
    ("zero_length_character_string", "2200F"),
    ("floating_point_exception", "22P01"),
    ("invalid_text_representation", "22P02"),
    ("invalid_binary_representation", "22P03"),
    ("bad_copy_file_format", "22P04"),
    ("untranslatable_character", "22P05"),
    ("datum_version_mismatch", "22P07"),
    ("not_an_xml_document", "2200L"),
    ("invalid_xml_document", "2200M"),
    ("invalid_xml_content", "2200N"),
    ("invalid_xml_comment", "2200S"),
    ("invalid_xml_processing_instruction", "2200T"),
    ("duplicate_json_object_key_value", "22030"),
    ("invalid_argument_for_sql_json_datetime_function", "22031"),
    ("invalid_json_text", "22032"),
    ("invalid_sql_json_subscript", "22033"),
    ("more_than_one_sql_json_item", "22034"),
    ("no_sql_json_item", "22035"),
    ("non_numeric_sql_json_item", "22036"),
    ("non_unique_keys_in_a_json_object", "22037"),
    ("singleton_sql_json_item_required", "22038"),
    ("sql_json_array_not_found", "22039"),
    ("sql_json_member_not_found", "2203A"),
    ("sql_json_number_not_found", "2203B"),
    ("sql_json_object_not_found", "2203C"),
    ("too_many_json_array_elements", "2203D"),
    ("too_many_json_object_members", "2203E"),
    ("sql_json_scalar_required", "2203F"),
    ("sql_json_item_cannot_be_cast_to_target_type", "2203G"),
    ("integrity_constraint_violation", "23000"),
    ("restrict_violation", "23001"),
    ("not_null_violation", "23502"),
    ("foreign_key_violation", "23503"),
    ("unique_violation", "23505"),
    ("check_violation", "23514"),
    ("exclusion_violation", "23P01"),
    ("invalid_cursor_state", "24000"),
    ("invalid_transaction_state", "25000"),
    ("active_sql_transaction", "25001"),
    ("branch_transaction_already_active", "25002"),
    ("held_cursor_requires_same_isolation_level", "25008"),
    ("inappropriate_access_mode_for_branch_transaction", "25003"),
    ("inappropriate_isolation_level_for_branch_transaction", "25004"),
    ("no_active_sql_transaction_for_branch_transaction", "25005"),
    ("read_only_sql_transaction", "25006"),
    ("schema_and_data_statement_mixing_not_supported", "25007"),
    ("no_active_sql_transaction", "25P01"),
    ("in_failed_sql_transaction", "25P02"),
    ("idle_in_transaction_session_timeout", "25P03"),
    ("transaction_timeout", "25P04"),
    ("invalid_sql_statement_name", "26000"),
    ("triggered_data_change_violation", "27000"),
    ("invalid_authorization_specification", "28000"),
    ("invalid_password", "28P01"),
    ("dependent_privilege_descriptors_still_exist", "2B000"),
    ("dependent_objects_still_exist", "2BP01"),
    ("invalid_transaction_termination", "2D000"),
    ("sql_routine_exception", "2F000"),
    ("function_executed_no_return_statement", "2F005"),
    ("modifying_sql_data_not_permitted", "2F002"),
    ("prohibited_sql_statement_attempted", "2F003"),
    ("reading_sql_data_not_permitted", "2F004"),
    ("invalid_cursor_name", "34000"),
    ("external_routine_exception", "38000"),
    ("containing_sql_not_permitted", "38001"),
    ("modifying_sql_data_not_permitted", "38002"),
    ("prohibited_sql_statement_attempted", "38003"),
    ("reading_sql_data_not_permitted", "38004"),
    ("external_routine_invocation_exception", "39000"),
    ("invalid_sqlstate_returned", "39001"),
    ("null_value_not_allowed", "39004"),
    ("trigger_protocol_violated", "39P01"),
    ("srf_protocol_violated", "39P02"),
    ("event_trigger_protocol_violated", "39P03"),
    ("savepoint_exception", "3B000"),
    ("invalid_savepoint_specification", "3B001"),
    ("invalid_catalog_name", "3D000"),
    ("invalid_schema_name", "3F000"),
    ("transaction_rollback", "40000"),
    ("transaction_integrity_constraint_violation", "40002"),
    ("serialization_failure", "40001"),
    ("statement_completion_unknown", "40003"),
    ("deadlock_detected", "40P01"),
    ("syntax_error_or_access_rule_violation", "42000"),
    ("syntax_error", "42601"),
    ("insufficient_privilege", "42501"),
    ("cannot_coerce", "42846"),
    ("grouping_error", "42803"),
    ("windowing_error", "42P20"),
    ("invalid_recursion", "42P19"),
    ("invalid_foreign_key", "42830"),
    ("invalid_name", "42602"),
    ("name_too_long", "42622"),
    ("reserved_name", "42939"),
    ("datatype_mismatch", "42804"),
    ("indeterminate_datatype", "42P18"),
    ("collation_mismatch", "42P21"),
    ("indeterminate_collation", "42P22"),
    ("wrong_object_type", "42809"),
    ("generated_always", "428C9"),
    ("undefined_column", "42703"),
    ("undefined_function", "42883"),
    ("undefined_table", "42P01"),
    ("undefined_parameter", "42P02"),
    ("undefined_object", "42704"),
    ("duplicate_column", "42701"),
    ("duplicate_cursor", "42P03"),
    ("duplicate_database", "42P04"),
    ("duplicate_function", "42723"),
    ("duplicate_prepared_statement", "42P05"),
    ("duplicate_schema", "42P06"),
    ("duplicate_table", "42P07"),
    ("duplicate_alias", "42712"),
    ("duplicate_object", "42710"),
    ("ambiguous_column", "42702"),
    ("ambiguous_function", "42725"),
    ("ambiguous_parameter", "42P08"),
    ("ambiguous_alias", "42P09"),
    ("invalid_column_reference", "42P10"),
    ("invalid_column_definition", "42611"),
    ("invalid_cursor_definition", "42P11"),
    ("invalid_database_definition", "42P12"),
    ("invalid_function_definition", "42P13"),
    ("invalid_prepared_statement_definition", "42P14"),
    ("invalid_schema_definition", "42P15"),
    ("invalid_table_definition", "42P16"),
    ("invalid_object_definition", "42P17"),
    ("with_check_option_violation", "44000"),
    ("insufficient_resources", "53000"),
    ("disk_full", "53100"),
    ("out_of_memory", "53200"),
    ("too_many_connections", "53300"),
    ("configuration_limit_exceeded", "53400"),
    ("program_limit_exceeded", "54000"),
    ("statement_too_complex", "54001"),
    ("too_many_columns", "54011"),
    ("too_many_arguments", "54023"),
    ("object_not_in_prerequisite_state", "55000"),
    ("object_in_use", "55006"),
    ("cant_change_runtime_param", "55P02"),
    ("lock_not_available", "55P03"),
    ("unsafe_new_enum_value_usage", "55P04"),
    ("operator_intervention", "57000"),
    ("query_canceled", "57014"),
    ("admin_shutdown", "57P01"),
    ("crash_shutdown", "57P02"),
    ("cannot_connect_now", "57P03"),
    ("database_dropped", "57P04"),
    ("idle_session_timeout", "57P05"),
    ("system_error", "58000"),
    ("io_error", "58030"),
    ("undefined_file", "58P01"),
    ("duplicate_file", "58P02"),
    ("file_name_too_long", "58P03"),
    ("config_file_error", "F0000"),
    ("lock_file_exists", "F0001"),
    ("fdw_error", "HV000"),
    ("fdw_column_name_not_found", "HV005"),
    ("fdw_dynamic_parameter_value_needed", "HV002"),
    ("fdw_function_sequence_error", "HV010"),
    ("fdw_inconsistent_descriptor_information", "HV021"),
    ("fdw_invalid_attribute_value", "HV024"),
    ("fdw_invalid_column_name", "HV007"),
    ("fdw_invalid_column_number", "HV008"),
    ("fdw_invalid_data_type", "HV004"),
    ("fdw_invalid_data_type_descriptors", "HV006"),
    ("fdw_invalid_descriptor_field_identifier", "HV091"),
    ("fdw_invalid_handle", "HV00B"),
    ("fdw_invalid_option_index", "HV00C"),
    ("fdw_invalid_option_name", "HV00D"),
    ("fdw_invalid_string_length_or_buffer_length", "HV090"),
    ("fdw_invalid_string_format", "HV00A"),
    ("fdw_invalid_use_of_null_pointer", "HV009"),
    ("fdw_too_many_handles", "HV014"),
    ("fdw_out_of_memory", "HV001"),
    ("fdw_no_schemas", "HV00P"),
    ("fdw_option_name_not_found", "HV00J"),
    ("fdw_reply_handle", "HV00K"),
    ("fdw_schema_not_found", "HV00Q"),
    ("fdw_table_not_found", "HV00R"),
    ("fdw_unable_to_create_execution", "HV00L"),
    ("fdw_unable_to_create_reply", "HV00M"),
    ("fdw_unable_to_establish_connection", "HV00N"),
    ("plpgsql_error", "P0000"),
    ("raise_exception", "P0001"),
    ("no_data_found", "P0002"),
    ("too_many_rows", "P0003"),
    ("assert_failure", "P0004"),
    ("internal_error", "XX000"),
    ("data_corrupted", "XX001"),
    ("index_corrupted", "XX002"),
];

/// Whether an exception handler's `condition` takes an error of `code`:
/// `others` (all but a cancel or a failed assertion, as in PostgreSQL), an
/// SQLSTATE written out, or a condition's name.
pub(crate) fn takes(condition: &str, code: &str) -> bool {
    if condition == "others" {
        return !matches!(code, "57014" | "P0004");
    }
    // A class's own condition (`…000`) takes the whole class.
    let covers = |named: &str| named == code || named.ends_with("000") && code.get(..2) == named.get(..2);
    if is_sqlstate(condition) {
        return covers(condition);
    }
    NAMES.iter().any(|(name, named)| *name == condition && covers(named))
}

/// The SQLSTATE of the condition a `RAISE` names, by its name or as its five
/// characters; `None` for one PostgreSQL does not know.
pub(crate) fn code_of(condition: &str) -> Option<&str> {
    if is_sqlstate(condition) {
        return Some(condition);
    }
    NAMES.iter().find(|(name, _)| *name == condition).map(|(_, code)| *code)
}

pub(crate) fn is_sqlstate(condition: &str) -> bool {
    condition.len() == 5 && condition.bytes().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
}

/// The refusal of the first condition in `body` that PostgreSQL does not know.
/// Asked where a body is written (`CREATE FUNCTION`, `DO`), not where a kept
/// one runs: such a handler takes no error, and the rest of it goes on
/// working.
pub(crate) fn unknown_condition(body: &[PlStmt]) -> Option<(&'static str, String)> {
    crate::core::stack_limit::must();
    body.iter().find_map(|stmt| match stmt {
        PlStmt::Block { body, handlers } => unknown_condition(body).or_else(|| {
            handlers.iter().find_map(|(conditions, run)| conditions.iter().find_map(|c| refusal(c)).or_else(|| unknown_condition(run)))
        }),
        PlStmt::If { branches, otherwise } | PlStmt::Case { branches, otherwise, .. } => {
            branches.iter().find_map(|(_, run)| unknown_condition(run)).or_else(|| unknown_condition(otherwise))
        }
        PlStmt::ForQuery { body, .. } | PlStmt::ForRange { body, .. } | PlStmt::While { body, .. } | PlStmt::Named { body, .. } => {
            unknown_condition(body)
        }
        PlStmt::Scoped { block, .. } => unknown_condition(std::slice::from_ref(&**block)),
        PlStmt::Raise { condition: Some(condition), .. } if code_of(condition).is_none() => {
            Some(("42704", format!("unrecognized exception condition \"{condition}\"")))
        }
        _ => None,
    })
}

/// The refusal of a `RETURN NEXT` or a `RETURN QUERY` in `body`, that of a
/// function which returns no set: PostgreSQL finds it where the body is
/// written, and not only when it is run.
pub(crate) fn set_returned(body: &[PlStmt]) -> Option<(&'static str, String)> {
    crate::core::stack_limit::must();
    let refused = |what: &str| Some(("42804", format!("cannot use RETURN {what} in a non-SETOF function")));
    body.iter().find_map(|stmt| match stmt {
        PlStmt::ReturnNext(_) => refused("NEXT"),
        PlStmt::ReturnQuery { .. } => refused("QUERY"),
        PlStmt::Block { body, handlers } => set_returned(body).or_else(|| handlers.iter().find_map(|(_, run)| set_returned(run))),
        PlStmt::If { branches, otherwise } | PlStmt::Case { branches, otherwise, .. } => {
            branches.iter().find_map(|(_, run)| set_returned(run)).or_else(|| set_returned(otherwise))
        }
        PlStmt::ForQuery { body, .. } | PlStmt::ForRange { body, .. } | PlStmt::While { body, .. } | PlStmt::Named { body, .. } => set_returned(body),
        PlStmt::Scoped { block, .. } => set_returned(std::slice::from_ref(&**block)),
        _ => None,
    })
}

/// The refusal of a `RETURN` or a `RETURN NEXT` with a value in `body`, that
/// of a function which answers with its `OUT` parameters.
pub(crate) fn value_returned(body: &[PlStmt]) -> Option<(&'static str, String)> {
    crate::core::stack_limit::must();
    let some = |value: &Option<String>| value.as_deref().is_some_and(|v| !v.trim().is_empty());
    let refused = |what: &str| Some(("42804", format!("{what} cannot have a parameter in function with OUT parameters")));
    body.iter().find_map(|stmt| match stmt {
        PlStmt::Return(value) if some(value) => refused("RETURN"),
        PlStmt::ReturnNext(value) if some(value) => refused("RETURN NEXT"),
        PlStmt::Block { body, handlers } => value_returned(body).or_else(|| handlers.iter().find_map(|(_, run)| value_returned(run))),
        PlStmt::If { branches, otherwise } | PlStmt::Case { branches, otherwise, .. } => {
            branches.iter().find_map(|(_, run)| value_returned(run)).or_else(|| value_returned(otherwise))
        }
        PlStmt::ForQuery { body, .. } | PlStmt::ForRange { body, .. } | PlStmt::While { body, .. } | PlStmt::Named { body, .. } => value_returned(body),
        PlStmt::Scoped { block, .. } => value_returned(std::slice::from_ref(&**block)),
        _ => None,
    })
}

/// The refusal of a `RETURN` with a value in `body`, that of a function which
/// returns a set or `void`.
pub(crate) fn value_not_taken(body: &[PlStmt], returns_set: bool) -> Option<(&'static str, String)> {
    crate::core::stack_limit::must();
    let within = |body: &[PlStmt]| value_not_taken(body, returns_set);
    body.iter().find_map(|stmt| match stmt {
        PlStmt::Return(Some(value)) if !value.trim().is_empty() => Some(("42804", match returns_set {
            true => "RETURN cannot have a parameter in function returning set (HINT: Use RETURN NEXT or RETURN QUERY.)".to_string(),
            false => "RETURN cannot have a parameter in function returning void".to_string(),
        })),
        PlStmt::Block { body, handlers } => within(body).or_else(|| handlers.iter().find_map(|(_, run)| within(run))),
        PlStmt::If { branches, otherwise } | PlStmt::Case { branches, otherwise, .. } => {
            branches.iter().find_map(|(_, run)| within(run)).or_else(|| within(otherwise))
        }
        PlStmt::ForQuery { body, .. } | PlStmt::ForRange { body, .. } | PlStmt::While { body, .. } | PlStmt::Named { body, .. } => within(body),
        PlStmt::Scoped { block, .. } => within(std::slice::from_ref(&**block)),
        _ => None,
    })
}

/// What is refused of a body where it is written: [`unknown_condition`], and
/// an `EXIT` or a `CONTINUE` with nothing to leave.
pub(crate) fn refused_body(body: &[PlStmt]) -> Option<(&'static str, String)> {
    unknown_condition(body).or_else(|| unplaced_leave(body, &mut Vec::new(), false).map(|message| ("42601", message)))
}

pub(crate) fn outside_a_loop(exit: bool) -> &'static str {
    if exit { "EXIT cannot be used outside a loop, unless it has a label" } else { "CONTINUE cannot be used outside a loop" }
}

/// `labels`: those around `body`, each with whether it is a loop's.
fn unplaced_leave<'a>(body: &'a [PlStmt], labels: &mut Vec<(&'a str, bool)>, in_loop: bool) -> Option<String> {
    crate::core::stack_limit::must();
    for stmt in body {
        let found = match stmt {
            PlStmt::Leave { exit, label: None, .. } => (!in_loop).then(|| outside_a_loop(*exit).to_string()),
            PlStmt::Leave { exit, label: Some(label), .. } => {
                let label = if *exit { label.as_str() } else { label.strip_suffix(TURN).unwrap_or(label) };
                match labels.iter().rev().find(|(name, _)| *name == label) {
                    None => Some(format!("there is no label \"{label}\" attached to any block or loop enclosing this statement")),
                    Some((_, false)) if !exit => Some(format!("block label \"{label}\" cannot be used in CONTINUE")),
                    Some(_) => None,
                }
            }
            // The body of a labelled loop: the label is on the loop.
            PlStmt::Named { label, body } if label.ends_with(TURN) => unplaced_leave(body, labels, in_loop),
            PlStmt::Named { label, body } => {
                let turn = match body.as_slice() {
                    [PlStmt::ForQuery { body, .. } | PlStmt::ForRange { body, .. } | PlStmt::While { body, .. }] => body.first(),
                    _ => None,
                };
                let is_loop = matches!(turn, Some(PlStmt::Named { label: turn, .. }) if turn.strip_suffix(TURN) == Some(label.as_str()));
                labels.push((label.as_str(), is_loop));
                let found = unplaced_leave(body, labels, in_loop);
                labels.pop();
                found
            }
            PlStmt::ForQuery { body, .. } | PlStmt::ForRange { body, .. } | PlStmt::While { body, .. } => unplaced_leave(body, labels, true),
            PlStmt::Block { body, handlers } => {
                let mut found = unplaced_leave(body, labels, in_loop);
                for (_, run) in handlers {
                    found = found.or_else(|| unplaced_leave(run, labels, in_loop));
                }
                found
            }
            PlStmt::If { branches, otherwise } | PlStmt::Case { branches, otherwise, .. } => {
                let mut found = None;
                for run in branches.iter().map(|(_, run)| run).chain(std::iter::once(otherwise)) {
                    found = found.or_else(|| unplaced_leave(run, labels, in_loop));
                }
                found
            }
            PlStmt::Scoped { block, .. } => unplaced_leave(std::slice::from_ref(&**block), labels, in_loop),
            _ => None,
        };
        if found.is_some() {
            return found;
        }
    }
    None
}

fn refusal(condition: &str) -> Option<(&'static str, String)> {
    if condition == "others" || is_sqlstate(condition) || NAMES.iter().any(|(name, _)| *name == condition) {
        return None;
    }
    // `SQLSTATE '22'`, kept in capitals: a name has a small letter in it.
    if !condition.bytes().any(|c| c.is_ascii_lowercase()) {
        return Some(("42601", format!("invalid SQLSTATE code at or near \"'{condition}'\"")));
    }
    Some(("42704", format!("unrecognized exception condition \"{condition}\"")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::rql::triggers::parse_plpgsql;

    #[test]
    fn a_condition_takes_its_codes() {
        for (condition, code, takes_it) in [
            ("others", "22012", true),
            ("others", "57014", false),
            ("division_by_zero", "22012", true),
            ("data_exception", "22012", true),
            ("22000", "22012", true),
            ("22012", "22000", false),
            ("null_value_not_allowed", "22004", true),
            ("null_value_not_allowed", "39004", true),
            ("string_data_right_truncation", "01004", false),
        ] {
            assert_eq!(takes(condition, code), takes_it, "{condition} {code}");
        }
    }

    #[test]
    fn an_exit_has_something_to_leave() {
        let said = |body: &str| refused_body(&parse_plpgsql(body).unwrap().body).map(|(_, message)| message).unwrap_or_default();
        for (body, message) in [
            ("BEGIN EXIT; END", "EXIT cannot be used outside a loop, unless it has a label"),
            ("BEGIN IF true THEN CONTINUE; END IF; END", "CONTINUE cannot be used outside a loop"),
            ("BEGIN <<b>> BEGIN CONTINUE b; END; END", "block label \"b\" cannot be used in CONTINUE"),
            ("<<o>> BEGIN LOOP CONTINUE o; END LOOP; END", "block label \"o\" cannot be used in CONTINUE"),
            ("BEGIN LOOP EXIT zz; END LOOP; END", "there is no label \"zz\" attached to any block or loop enclosing this statement"),
            ("BEGIN <<a>> LOOP EXIT; END LOOP; EXIT a; END", "there is no label \"a\" attached to any block or loop enclosing this statement"),
            ("<<o>> BEGIN LOOP EXIT o; END LOOP; END", ""),
            ("<<o>> BEGIN EXIT o; END", ""),
            ("BEGIN <<a>> LOOP LOOP CONTINUE a; EXIT a; EXIT; END LOOP; END LOOP; END", ""),
            ("BEGIN <<b>> BEGIN NULL; EXCEPTION WHEN others THEN EXIT b; END; END", ""),
        ] {
            assert_eq!(said(body), message, "{body}");
        }
    }

    #[test]
    fn an_unknown_condition_is_found_wherever_it_stands() {
        let refused = |body: &str| unknown_condition(&parse_plpgsql(body).unwrap().body).map(|(code, _)| code);
        for handler in ["others", "fdw_error OR \"division_by_zero\"", "Unique_Violation", "SQLSTATE '22012'"] {
            assert_eq!(refused(&format!("BEGIN NULL; EXCEPTION WHEN {handler} THEN NULL; END")), None, "{handler}");
        }
        for body in [
            "BEGIN NULL; EXCEPTION WHEN others OR bogus THEN NULL; END",
            "BEGIN NULL; EXCEPTION WHEN no_data THEN NULL; END",
            "BEGIN IF true THEN NULL; ELSE BEGIN NULL; EXCEPTION WHEN bogus THEN NULL; END; END IF; END",
            "BEGIN LOOP BEGIN NULL; EXCEPTION WHEN bogus THEN NULL; END; END LOOP; END",
            "BEGIN NULL; EXCEPTION WHEN others THEN BEGIN NULL; EXCEPTION WHEN bogus THEN NULL; END; END",
        ] {
            assert_eq!(refused(body), Some("42704"), "{body}");
        }
        assert_eq!(refused("BEGIN NULL; EXCEPTION WHEN SQLSTATE '22' THEN NULL; END"), Some("42601"));
        assert_eq!(refused("BEGIN RAISE no_such_thing; END"), Some("42704"));
        assert_eq!(refused("BEGIN DECLARE BEGIN RAISE NOTICE others USING HINT = 'h'; END; END"), Some("42704"));
        assert_eq!(refused("BEGIN RAISE unique_violation; RAISE SQLSTATE '45000'; END"), None);
    }
}
