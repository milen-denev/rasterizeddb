//! What a view keeps beside its query: whether what is written through it is
//! checked against its condition, whether that condition is tested before its
//! reader's, and the defaults of its columns.
//!
//! Kept among the relations the view depends on (`ViewDef::deps`), each on a
//! line that begins as no relation's name does: a version that does not know
//! them passes over them, and reads the view as it did.

use super::views::Refusal;

/// What such a line begins with.
const MARK: char = '\u{1}';

/// `WITH CHECK OPTION`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckOption {
    /// A written row is held to this view's condition, and to those under it
    /// that ask it themselves.
    Local,
    /// To those of every view under it.
    Cascaded,
}

impl CheckOption {
    /// As `pg_class.reloptions` has it.
    pub fn word(self) -> &'static str {
        match self {
            CheckOption::Local => "local",
            CheckOption::Cascaded => "cascaded",
        }
    }

    pub fn parse(word: &str) -> Option<CheckOption> {
        [CheckOption::Local, CheckOption::Cascaded].into_iter().find(|o| word.eq_ignore_ascii_case(o.word()))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ViewSettings {
    pub check: Option<CheckOption>,
    /// `security_barrier`.
    pub barrier: bool,
    /// The columns `ALTER VIEW … SET DEFAULT` gave one, with its expression.
    pub defaults: Vec<(String, String)>,
    /// Its query was written with a `WITH`, whose items stand in its `FROM` by
    /// now (`sql_scan::with_over_derived_tables`): it is not written through.
    pub had_with: bool,
}

impl ViewSettings {
    /// The lines that keep it.
    pub(super) fn lines(&self) -> Vec<String> {
        let mut out = Vec::new();
        out.extend(self.check.map(|c| format!("{MARK}check={}", c.word())));
        out.extend(self.barrier.then(|| format!("{MARK}barrier")));
        out.extend(self.had_with.then(|| format!("{MARK}with")));
        out.extend(self.defaults.iter().map(|(column, value)| format!("{MARK}default={}\t{}", kept(column), kept(value))));
        out
    }

    /// What `lines` keep, taken out of them.
    pub(super) fn taken_from(lines: &mut Vec<String>) -> ViewSettings {
        let mut out = ViewSettings::default();
        lines.retain(|line| {
            let Some(said) = line.strip_prefix(MARK) else { return true };
            if let Some(word) = said.strip_prefix("check=") {
                out.check = CheckOption::parse(word);
            } else if said == "barrier" {
                out.barrier = true;
            } else if said == "with" {
                out.had_with = true;
            } else if let Some((column, value)) = said.strip_prefix("default=").and_then(|d| d.split_once('\t')) {
                out.defaults.push((read(column), read(value)));
            }
            false
        });
        out
    }

    pub fn set_default(&mut self, column: &str, value: Option<String>) {
        self.defaults.retain(|(c, _)| c != column);
        if let Some(value) = value {
            self.defaults.push((column.to_string(), value));
        }
    }

    /// With what `options` say.
    pub fn with(&self, options: &ViewOptions) -> ViewSettings {
        ViewSettings {
            check: options.check.unwrap_or(self.check),
            barrier: options.barrier.unwrap_or(self.barrier),
            defaults: self.defaults.clone(),
            had_with: self.had_with,
        }
    }
}

/// `text` on one line, without a tab.
fn kept(text: &str) -> String {
    text.replace('\\', "\\\\").replace('\n', "\\n").replace('\t', "\\t")
}

fn read(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => match chars.next() {
                Some('n') => out.push('\n'),
                Some('t') => out.push('\t'),
                Some(other) => out.push(other),
                None => {}
            },
            c => out.push(c),
        }
    }
    out
}

/// What `WITH (…)`, `SET (…)` or `RESET (…)` says; `None` where it says
/// nothing of an option.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ViewOptions {
    pub invoker: Option<bool>,
    pub barrier: Option<bool>,
    pub check: Option<Option<CheckOption>>,
}

/// The options written in `list`, the text between the parentheses; `resets`
/// where they are names alone, put back to what they are without.
pub(super) fn options(list: &str, resets: bool) -> Result<ViewOptions, Refusal> {
    let mut out = ViewOptions::default();
    let mut seen: Vec<String> = Vec::new();
    for option in crate::core::sql_scan::split_top_level(list, b',') {
        let (name, value) = match option.split_once('=') {
            Some((name, value)) => (name.trim(), Some(value.trim().trim_matches('\''))),
            None => (option.trim(), None),
        };
        let name = name.trim_matches('"').to_ascii_lowercase();
        if !matches!(name.as_str(), "security_invoker" | "security_barrier" | "check_option") {
            return Err(("22023", format!("unrecognized parameter \"{name}\"")));
        }
        if seen.contains(&name) {
            return Err(("22023", format!("parameter \"{name}\" specified more than once")));
        }
        seen.push(name.clone());
        if resets {
            if value.is_some() {
                return Err(("42601", "RESET must not include values for parameters".to_string()));
            }
            match name.as_str() {
                "security_invoker" => out.invoker = Some(false),
                "security_barrier" => out.barrier = Some(false),
                _ => out.check = Some(None),
            }
            continue;
        }
        if name == "check_option" {
            let word = value.unwrap_or("true");
            let check = CheckOption::parse(word).ok_or_else(|| {
                let told = "invalid value for enum option \"check_option\"";
                ("22023", format!("{told}: {word} (DETAIL: Valid values are \"local\" and \"cascaded\".)"))
            })?;
            out.check = Some(Some(check));
            continue;
        }
        let on = match value.map(str::to_ascii_lowercase).as_deref() {
            None | Some("true" | "on" | "yes" | "1" | "t" | "y") => true,
            Some("false" | "off" | "no" | "0" | "f" | "n") => false,
            Some(other) => return Err(("22023", format!("invalid value for boolean option \"{name}\": {other}"))),
        };
        match name.as_str() {
            "security_invoker" => out.invoker = Some(on),
            _ => out.barrier = Some(on),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_a_view_keeps_is_read_back_and_leaves_its_relations() {
        let settings = ViewSettings {
            check: Some(CheckOption::Cascaded),
            barrier: true,
            defaults: vec![("a\tb".into(), "'x\\n\ny'".into()), ("c".into(), "1".into())],
            had_with: true,
        };
        let mut lines = vec!["t".to_string()];
        lines.extend(settings.lines());
        assert!(lines.iter().all(|l| !l.contains('\n')), "{lines:?}");
        assert_eq!(ViewSettings::taken_from(&mut lines), settings);
        assert_eq!(lines, ["t"]);
        assert_eq!(ViewSettings::taken_from(&mut lines), ViewSettings::default());
        assert!(ViewSettings::default().lines().is_empty());
    }

    #[test]
    fn options_are_read() {
        assert_eq!(options("check_option = LOCAL", false).unwrap().check, Some(Some(CheckOption::Local)));
        assert_eq!(options("security_barrier, security_invoker=false", false).unwrap().barrier, Some(true));
        assert_eq!(options("check_option", true).unwrap().check, Some(None));
        for (list, code) in [("check_option=on", "22023"), ("fillfactor=1", "22023"), ("security_barrier=maybe", "22023")] {
            assert_eq!(options(list, false).unwrap_err().0, code, "{list}");
        }
        assert_eq!(options("check_option=local", true).unwrap_err().0, "42601");
    }
}
