//! The SET options under which a batch does not run: `SHOWPLAN_XML`,
//! `SHOWPLAN_ALL` and `SHOWPLAN_TEXT` (it answers its plan), and
//! `PARSEONLY` (its syntax is checked). `NOEXEC` is a statement's own
//! (`conn::Session::simple`).
//!
//! The plan is the shape a tool reads, with each statement's text and kind.
//! It carries no operators and no costs: the engine's plan has none in SQL
//! Server's terms, and a made-up number would be read as one. `EXPLAIN` over
//! the PostgreSQL protocol gives the engine's own plan.

use crate::pgwire::proxied::PgField;
use crate::sqlcompat::{Token, kw};

use super::translate::{Stmt, TsqlError};

/// What a batch answers instead of running.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PlanMode {
    Off,
    Xml,
    All,
    Text,
}

/// SET PARSEONLY as a batch leaves it.
#[derive(Debug, PartialEq)]
pub(crate) struct ParseOnly {
    pub(crate) on: bool,
    /// Where the batch runs from: after its last SET PARSEONLY OFF. `None`:
    /// nothing of it runs.
    pub(crate) run_from: Option<usize>,
}

/// SQL Server's 1067.
pub(crate) fn not_alone() -> TsqlError {
    let mut e = TsqlError::new(1067, "The SET SHOWPLAN statements must be the only statements in the batch.");
    e.class = 15;
    e
}

/// `SET <option> ON|OFF` at `i`: whether ON.
fn set_at(tokens: &[Token], i: usize, option: &str) -> Option<bool> {
    if !(kw(tokens, i, "SET") && kw(tokens, i + 1, option)) {
        return None;
    }
    if kw(tokens, i + 2, "ON") {
        Some(true)
    } else if kw(tokens, i + 2, "OFF") {
        Some(false)
    } else {
        None
    }
}

/// The batch's own SET PARSEONLY statements, `was` being the option before
/// it; `None` when it has none. The option is set as the batch is parsed, so
/// an ON anywhere keeps all of it from running.
pub(crate) fn parse_only(tokens: &[Token], was: bool) -> Option<ParseOnly> {
    let mut seen = None;
    let mut any_on = false;
    for i in 0..tokens.len() {
        if let Some(on) = set_at(tokens, i, "PARSEONLY") {
            any_on |= on;
            seen = Some((on, i + 3));
        }
    }
    let (on, after) = seen?;
    let run_from = match (any_on, was) {
        (true, _) => None,
        (false, true) => Some(after),
        // Off already: an OFF changes nothing.
        (false, false) => Some(0),
    };
    Some(ParseOnly { on, run_from })
}

/// The mode a batch that is one SET SHOWPLAN_* statement sets; an error when
/// it holds more; `None` when it holds none.
pub(crate) fn showplan(tokens: &[Token]) -> Option<Result<PlanMode, TsqlError>> {
    const MODES: &[(&str, PlanMode)] =
        &[("SHOWPLAN_XML", PlanMode::Xml), ("SHOWPLAN_ALL", PlanMode::All), ("SHOWPLAN_TEXT", PlanMode::Text)];
    for i in 0..tokens.len() {
        if !kw(tokens, i, "SET") {
            continue;
        }
        for (option, mode) in MODES {
            if let Some(on) = set_at(tokens, i, option) {
                let alone = tokens.iter().enumerate().all(|(k, t)| (i..i + 3).contains(&k) || t.is_op(";"));
                return Some(if alone { Ok(if on { *mode } else { PlanMode::Off }) } else { Err(not_alone()) });
            }
        }
    }
    None
}

/// A batch's statements in order, each its text and its kind.
fn statements<'t>(stmts: &[Stmt], text: &'t str, out: &mut Vec<(&'t str, String)>) {
    let source = |tokens: &[Token]| match (tokens.first(), tokens.last()) {
        (Some(a), Some(b)) => text.get(a.span.0..b.span.1).unwrap_or("").trim(),
        _ => "",
    };
    for s in stmts {
        match s {
            Stmt::Simple(tokens) => {
                let kind = match tokens.first().and_then(|t| t.upper()).as_deref() {
                    Some("SELECT") if tokens.iter().any(|t| t.is_word("INTO")) => "SELECT INTO".to_string(),
                    Some("WITH") => super::translate::with_write::verb(tokens).unwrap_or("SELECT").to_string(),
                    Some(w @ ("CREATE" | "ALTER" | "DROP")) => {
                        let object = tokens.get(1).and_then(|t| t.upper()).unwrap_or_default();
                        format!("{w} {object}").trim_end().to_string()
                    }
                    Some(w) => w.to_string(),
                    None => "SELECT".to_string(),
                };
                out.push((source(tokens), kind));
            }
            Stmt::Block(body) => statements(body, text, out),
            Stmt::If { condition, then, otherwise } => {
                out.push((source(condition), "COND".to_string()));
                statements(std::slice::from_ref(then.as_ref()), text, out);
                if let Some(o) = otherwise {
                    statements(std::slice::from_ref(o.as_ref()), text, out);
                }
            }
            Stmt::While { condition, body } => {
                out.push((source(condition), "COND".to_string()));
                statements(std::slice::from_ref(body.as_ref()), text, out);
            }
            Stmt::Try { body, catch } => {
                statements(body, text, out);
                statements(catch, text, out);
            }
        }
    }
}

/// `text` as an XML attribute's value; characters XML has no place for go.
fn attribute(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\n' => out.push_str("&#xa;"),
            '\r' => out.push_str("&#xd;"),
            '\t' => out.push_str("&#x9;"),
            c if (c as u32) < 0x20 || matches!(c as u32, 0xfffe | 0xffff) => {}
            c => out.push(c),
        }
    }
    out
}

/// The result a batch answers in place of running.
pub(crate) fn answer(mode: PlanMode, text: &str, stmts: &[Stmt]) -> (Vec<PgField>, Vec<Vec<Option<String>>>) {
    let field = |name: &str, oid: u32| PgField {
        name: name.to_string(),
        table_oid: 0,
        column: 0,
        type_oid: oid,
        type_size: -1,
        type_modifier: -1,
    };
    let mut list = Vec::new();
    statements(stmts, text, &mut list);
    match mode {
        PlanMode::Xml | PlanMode::Off => {
            let mut xml = String::from(
                "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.1000.6\"><BatchSequence><Batch><Statements>",
            );
            for (k, (sql, kind)) in list.iter().enumerate() {
                xml.push_str(&format!(
                    "<StmtSimple StatementText=\"{}\" StatementId=\"{}\" StatementCompId=\"{}\" StatementType=\"{}\"/>",
                    attribute(sql),
                    k + 1,
                    k + 1,
                    attribute(kind)
                ));
            }
            xml.push_str("</Statements></Batch></BatchSequence></ShowPlanXML>");
            (vec![field("Microsoft SQL Server 2005 XML Showplan", 25)], vec![vec![Some(xml)]])
        }
        PlanMode::Text => {
            (vec![field("StmtText", 25)], list.iter().map(|(sql, _)| vec![Some(sql.to_string())]).collect())
        }
        PlanMode::All => {
            const COLUMNS: &[(&str, u32)] = &[
                ("StmtText", 25),
                ("StmtId", 23),
                ("NodeId", 23),
                ("Parent", 23),
                ("PhysicalOp", 25),
                ("LogicalOp", 25),
                ("Argument", 25),
                ("DefinedValues", 25),
                ("EstimateRows", 701),
                ("EstimateIO", 701),
                ("EstimateCPU", 701),
                ("AvgRowSize", 23),
                ("TotalSubtreeCost", 701),
                ("OutputList", 25),
                ("Warnings", 25),
                ("Type", 25),
                ("Parallel", 16),
                ("EstimateExecutions", 701),
            ];
            let rows = list
                .iter()
                .enumerate()
                .map(|(k, (sql, kind))| {
                    let n = Some((k + 1).to_string());
                    COLUMNS
                        .iter()
                        .map(|(name, _)| match *name {
                            "StmtText" => Some(sql.to_string()),
                            "StmtId" | "NodeId" => n.clone(),
                            "Parent" => Some("0".to_string()),
                            "Type" => Some(kind.clone()),
                            _ => None,
                        })
                        .collect()
                })
                .collect();
            (COLUMNS.iter().map(|(n, oid)| field(n, *oid)).collect(), rows)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mssql::{lex, translate};

    fn tokens(sql: &str) -> Vec<Token> {
        lex::lex(sql).unwrap_or_else(|_| panic!("{sql} does not lex"))
    }

    /// Mutation: letting an ON act only on what follows it runs the DELETE
    /// before it, which SQL Server does not.
    #[test]
    fn parseonly_holds_the_whole_batch_back() {
        assert_eq!(parse_only(&tokens("SELECT 1"), true), None);
        assert_eq!(
            parse_only(&tokens("DELETE t; SET PARSEONLY ON"), false),
            Some(ParseOnly { on: true, run_from: None })
        );
        assert_eq!(
            parse_only(&tokens("SET PARSEONLY OFF"), true),
            Some(ParseOnly { on: false, run_from: Some(3) })
        );
        assert_eq!(
            parse_only(&tokens("SET PARSEONLY OFF SELECT 1"), false),
            Some(ParseOnly { on: false, run_from: Some(0) })
        );
    }

    /// Mutation: taking a SET SHOWPLAN anywhere in a batch turns the plan
    /// off for a batch that also deletes.
    #[test]
    fn showplan_is_set_alone() {
        assert!(matches!(showplan(&tokens("SET SHOWPLAN_XML ON;")), Some(Ok(PlanMode::Xml))));
        assert!(matches!(showplan(&tokens("set showplan_text off")), Some(Ok(PlanMode::Off))));
        assert!(matches!(showplan(&tokens("SET SHOWPLAN_ALL OFF DELETE t")), Some(Err(e)) if e.number == 1067));
        assert!(showplan(&tokens("UPDATE t SET showplan_all = 1")).is_none());
    }

    /// Mutation: the first verb found anywhere called a MERGE an INSERT.
    #[test]
    fn a_plan_names_the_write_behind_a_with() {
        let sql = "WITH n AS (SELECT 1 AS i) MERGE t USING n ON t.id = n.i WHEN NOT MATCHED THEN INSERT (id) VALUES (n.i); \
                   WITH n AS (SELECT 1 AS i) DELETE FROM t WHERE id IN (SELECT i FROM n); WITH n AS (SELECT 1 AS i) SELECT i FROM n";
        let stmts = translate::parse_batch(&tokens(sql)).unwrap_or_else(|e| panic!("{}", e.message));
        let mut out = Vec::new();
        statements(&stmts, sql, &mut out);
        let kinds: Vec<&str> = out.iter().map(|(_, kind)| kind.as_str()).collect();
        assert_eq!(kinds, ["MERGE", "DELETE", "SELECT"]);
    }

    /// Mutation: dropping `attribute` makes a document no reader parses.
    #[test]
    fn a_plan_names_each_statement() {
        let sql = "IF 1 < 2 DELETE t WHERE a = '<\"&'\nSELECT 1";
        let stmts = translate::parse_batch(&tokens(sql)).unwrap_or_else(|e| panic!("{}", e.message));
        let (fields, rows) = answer(PlanMode::Xml, sql, &stmts);
        assert_eq!(fields.len(), 1);
        let xml = rows[0][0].clone().unwrap();
        assert!(xml.contains("StatementText=\"DELETE t WHERE a = '&lt;&quot;&amp;'\""), "{xml}");
        assert!(xml.contains("StatementType=\"DELETE\"") && xml.contains("StatementText=\"SELECT 1\""), "{xml}");
        let (fields, rows) = answer(PlanMode::All, sql, &stmts);
        assert_eq!((fields.len(), rows.len()), (18, 3));
    }
}
