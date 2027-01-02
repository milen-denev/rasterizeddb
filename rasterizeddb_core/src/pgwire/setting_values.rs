//! Which values `DateStyle`, `client_encoding` and `work_mem` take. They are
//! accepted and not acted on, and PostgreSQL refuses a value that is none
//! (22023), so a script that depends on the refusal, or has a slip of the
//! pen, sees it here too. What a client sends as it connects, beside a `SET`,
//! is not looked at.

use super::set_config::word;

type Refusal = (&'static str, String);

/// Why the `SET` `stmt` of `key` (`set_config::change_of`) is refused; `None`
/// for a value the setting takes, any other setting, and a statement that is
/// not of the form `name {= | TO} value`.
pub(super) fn refused(stmt: &str, key: &str) -> Option<Refusal> {
    let (name, check): (_, fn(&str) -> Result<(), Refusal>) = match key {
        "datestyle" => ("DateStyle", date_style),
        "client_encoding" | "names" => ("client_encoding", client_encoding),
        "work_mem" => ("work_mem", work_mem),
        "standard_conforming_strings" => ("standard_conforming_strings", standard_strings),
        _ => return None,
    };
    let items = values(stmt, key)?;
    if name != "DateStyle" && items.len() > 1 {
        return Some(("22023", format!("SET {name} takes only one argument")));
    }
    check(&items.join(", ")).err()
}

fn invalid(name: &str, value: &str, why: &str) -> Refusal {
    ("22023", format!("invalid value for parameter \"{name}\": \"{value}\"{why}"))
}

/// Whether `stmt`, of `key`, is `SET [LOCAL | SESSION] key {= | TO} …` or
/// `RESET key`: of a parameter by its name, and not `SET NAMES`, `SET
/// TRANSACTION` or a statement of the engine's own.
pub(super) fn is_plain(stmt: &str, key: &str) -> bool {
    let (verb, mut rest) = word(stmt.trim().trim_end_matches(';').trim_end());
    let set = verb.eq_ignore_ascii_case("SET");
    loop {
        let (name, after) = word(rest);
        rest = after;
        if name.eq_ignore_ascii_case(key) {
            break;
        }
        if !set || !name.eq_ignore_ascii_case("LOCAL") && !name.eq_ignore_ascii_case("SESSION") {
            return false;
        }
    }
    if set { rest.starts_with('=') || word(rest).0.eq_ignore_ascii_case("TO") } else { rest.trim().is_empty() }
}

/// The refusal of a `SET` of a parameter without a value, or without `=` and
/// `TO`: acknowledged, `SET statement_timeout '5s'` set nothing.
pub(super) fn malformed(stmt: &str, key: &str) -> Option<Refusal> {
    // Statements of their own words, PostgreSQL's and the engine's.
    const OTHER_FORMS: &[&str] = &[
        "names", "role", "session_authorization", "timezone", "transaction", "constraints", "characteristics", "xml", "schema", "config",
        "filter",
    ];
    if OTHER_FORMS.contains(&key) {
        return None;
    }
    let (verb, mut rest) = word(stmt.trim().trim_end_matches(';').trim_end());
    if !verb.eq_ignore_ascii_case("SET") {
        return None;
    }
    if key == "catalog" {
        return Some(("0A000", "current database cannot be changed".to_string()));
    }
    loop {
        let (name, after) = word(rest);
        rest = after;
        if name.eq_ignore_ascii_case(key) {
            break;
        }
        if !name.eq_ignore_ascii_case("LOCAL") && !name.eq_ignore_ascii_case("SESSION") {
            return None;
        }
    }
    let value = match rest.strip_prefix('=') {
        Some(value) => value,
        None => match word(rest) {
            (to, value) if to.eq_ignore_ascii_case("TO") => value,
            _ if rest.is_empty() => rest,
            _ => {
                let near = rest.split_whitespace().next().unwrap_or(rest);
                return Some(("42601", format!("syntax error at or near \"{near}\"")));
            }
        },
    };
    value.trim().is_empty().then(|| ("42601", "syntax error at end of input".to_string()))
}

/// The items a `SET` gives its parameter, without their quotes; `None` for
/// a `RESET`, `DEFAULT` or no value.
pub(super) fn values(stmt: &str, key: &str) -> Option<Vec<String>> {
    let s = stmt.trim().trim_end_matches(';').trim_end();
    let (verb, mut rest) = word(s);
    if !verb.eq_ignore_ascii_case("SET") {
        return None;
    }
    loop {
        let (name, after) = word(rest);
        rest = after;
        if name.eq_ignore_ascii_case(key) {
            break;
        }
        // Only its scope is before the name.
        if !name.eq_ignore_ascii_case("LOCAL") && !name.eq_ignore_ascii_case("SESSION") {
            return None;
        }
    }
    // `SET NAMES 'utf8'` has neither.
    let value = match rest.strip_prefix('=') {
        Some(value) => value,
        None => match word(rest) {
            (to, value) if to.eq_ignore_ascii_case("TO") => value,
            _ if key == "names" => rest,
            _ => return None,
        },
    }
    .trim();
    if value.is_empty() || value.eq_ignore_ascii_case("DEFAULT") {
        return None;
    }
    let (mut items, mut item, mut chars) = (Vec::new(), String::new(), value.chars().peekable());
    let mut quoted = false;
    while let Some(c) = chars.next() {
        match c {
            '\'' | '"' => {
                quoted = true;
                while let Some(inner) = chars.next() {
                    if inner == c && chars.next_if_eq(&c).is_none() {
                        break;
                    }
                    item.push(inner);
                }
            }
            ',' => {
                items.push(std::mem::take(&mut item));
                quoted = false;
            }
            // Between the items; `- 1` is one number.
            c if c.is_whitespace() && (quoted || item.is_empty() || item == "-" || item == "+") => {}
            c => item.push(c),
        }
    }
    items.push(item);
    Some(items)
}

fn standard_strings(value: &str) -> Result<(), Refusal> {
    match super::parse_bool_setting(value) {
        Some(_) => Ok(()),
        None => Err(("22023", "parameter \"standard_conforming_strings\" requires a Boolean value".to_string())),
    }
}

/// PostgreSQL's `check_datestyle`: words between commas, one style and one
/// order of the date's fields.
fn date_style(value: &str) -> Result<(), Refusal> {
    let refuse = |why: &str| Err(invalid("DateStyle", value, why));
    if value.trim().is_empty() {
        return Ok(());
    }
    let (mut style, mut order) = (None, None);
    for item in value.split(',') {
        let item = item.trim();
        let item = item.strip_prefix('"').and_then(|i| i.strip_suffix('"')).unwrap_or(item);
        if item.is_empty() || item.contains(char::is_whitespace) {
            return refuse(" (a list of words between commas)");
        }
        let word = item.to_ascii_uppercase();
        let (slot, says) = match word.as_str() {
            "ISO" => (&mut style, "ISO"),
            "SQL" => (&mut style, "SQL"),
            "GERMAN" => (&mut style, "GERMAN"),
            w if w.starts_with("POSTGRES") => (&mut style, "POSTGRES"),
            "YMD" => (&mut order, "YMD"),
            "DMY" => (&mut order, "DMY"),
            w if w.starts_with("EURO") => (&mut order, "DMY"),
            "MDY" | "US" => (&mut order, "MDY"),
            w if w.starts_with("NONEURO") => (&mut order, "MDY"),
            "DEFAULT" => continue,
            _ => return refuse(&format!(" (unrecognized key word \"{item}\")")),
        };
        if slot.is_some_and(|was| was != says) {
            return refuse(" (conflicting \"DateStyle\" specifications)");
        }
        *slot = Some(says);
    }
    Ok(())
}

/// The names of PostgreSQL's encodings, read as it reads them: by their
/// letters and digits alone, in either case.
fn client_encoding(value: &str) -> Result<(), Refusal> {
    let name: String = value.chars().filter(char::is_ascii_alphanumeric).map(|c| c.to_ascii_lowercase()).collect();
    let numbered = |prefix: &str, known: &[u16]| {
        name.strip_prefix(prefix).is_some_and(|n| !n.starts_with('0') && n.parse().is_ok_and(|n: u16| known.contains(&n)))
    };
    const WINDOWS: &[u16] = &[866, 874, 932, 936, 949, 950, 1250, 1251, 1252, 1253, 1254, 1255, 1256, 1257, 1258];
    let known = matches!(
        name.as_str(),
        "abc" | "alt" | "big5" | "euccn" | "eucjis2004" | "eucjp" | "euckr" | "euctw" | "gb18030" | "gbk" | "johab" | "koi8"
            | "koi8r" | "koi8u" | "mskanji" | "shiftjis" | "shiftjis2004" | "sjis" | "sqlascii" | "tcvn" | "tcvn5712" | "uhc"
            | "unicode" | "utf8" | "vscii" | "win"
    ) || numbered("latin", &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
        || numbered("iso8859", &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 13, 14, 15, 16])
        || numbered("win", WINDOWS)
        || numbered("windows", WINDOWS);
    match name.as_str() {
        _ if known => Ok(()),
        "muleinternal" => Err(("0A000", invalid("client_encoding", value, "").1)),
        _ => Err(invalid("client_encoding", value, "")),
    }
}

/// PostgreSQL's `parse_int` for a setting in kilobytes, 64 of them at least.
fn work_mem(value: &str) -> Result<(), Refusal> {
    let refuse = |why: &str| Err(invalid("work_mem", value, why));
    let text = value.trim_ascii();
    let (sign, digits) = match text.as_bytes().first() {
        Some(b'-') => (-1.0, &text[1..]),
        Some(b'+') => (1.0, &text[1..]),
        _ => (1.0, text),
    };
    let run = |s: &str, pred: fn(&u8) -> bool| s.bytes().take_while(pred).count();
    let hex = digits.strip_prefix("0x").or_else(|| digits.strip_prefix("0X"));
    let (number, unit) = match hex {
        Some(h) => {
            let len = run(h, u8::is_ascii_hexdigit);
            (u64::from_str_radix(&h[..len], 16).ok().map(|n| n as f64), &h[len..])
        }
        None => {
            let mut len = run(digits, u8::is_ascii_digit);
            let whole = len;
            if digits[len..].starts_with('.') {
                len += 1 + run(&digits[len + 1..], u8::is_ascii_digit);
            }
            if len > 0 && digits[len..].starts_with(['e', 'E']) {
                let sign = usize::from(digits[len + 1..].starts_with(['-', '+']));
                match run(&digits[len + 1 + sign..], u8::is_ascii_digit) {
                    0 => {}
                    power => len += 1 + sign + power,
                }
            }
            // A whole number that begins with 0 is octal.
            let number = if len == whole && whole > 1 && digits.starts_with('0') {
                u64::from_str_radix(&digits[..len], 8).ok().map(|n| n as f64)
            } else {
                digits[..len].parse::<f64>().ok()
            };
            (number, &digits[len..])
        }
    };
    let Some(number) = number else { return refuse("") };
    let kilobytes = match unit.trim_ascii() {
        "" | "kB" => 1.0,
        "B" => 1.0 / 1024.0,
        "MB" => 1024.0,
        "GB" => 1024.0 * 1024.0,
        "TB" => 1024.0 * 1024.0 * 1024.0,
        _ => return refuse(" (valid units are \"B\", \"kB\", \"MB\", \"GB\" and \"TB\")"),
    };
    let size = (sign * number * kilobytes).round_ties_even();
    if size.abs() > f64::from(i32::MAX) {
        return refuse(" (the value exceeds the integer range)");
    }
    if size < 64.0 {
        let message = format!("{size} kB is outside the valid range for parameter \"work_mem\" (64 kB .. 2147483647 kB)");
        return Err(("22023", message));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every answer is PostgreSQL 18's.
    #[test]
    fn a_parameter_is_set_by_its_name() {
        for (stmt, key) in [("SET a = 1", "a"), ("set local A to 'x';", "a"), ("SET SESSION a=1", "a"), ("RESET a", "a")] {
            assert!(is_plain(stmt, key), "{stmt}");
        }
        for (stmt, key) in [("SET NAMES 'utf8'", "names"), ("SET TRANSACTION READ ONLY", "transaction"), ("SET a", "a"), ("RESET a b", "a"), ("SET TIME ZONE 'UTC'", "timezone")] {
            assert!(!is_plain(stmt, key), "{stmt}");
        }
    }

    #[test]
    fn a_value_that_is_none_is_refused() {
        let check = |stmt: &str, key: &str| refused(stmt, key).map(|(code, _)| code);
        for value in [
            "'ISO, MDY'", "iso, dmy", "'ISO', 'DMY'", "''", "'european'", "'us'", "'noneuro'", "'default'", "'postgres'",
            "'postgresql, ymd'", "'german'", "'ISO, ISO'", "ISO", "\"iso\"", "'iso,mdy'", "DEFAULT",
        ] {
            assert_eq!(check(&format!("SET DateStyle = {value};"), "datestyle"), None, "{value}");
        }
        for value in ["'bogus'", "'ISO, bogus'", "'ISO, SQL'", "'MDY, DMY'", "'isox'", "'ISO,'", "'ISO MDY'", "5"] {
            assert_eq!(check(&format!("set session datestyle to {value}"), "datestyle"), Some("22023"), "{value}");
        }
        for value in [
            "'UTF8'", "'utf-8'", "utf8", "'unicode'", "'UNICODE'", "'LATIN1'", "'SQL_ASCII'", "'WIN1252'", "'windows-1252'",
            "'U T F 8'", "'BIG5'", "'ISO-8859-15'", "'EUC_JP'", "default",
        ] {
            assert_eq!(check(&format!("SET client_encoding TO {value}"), "client_encoding"), None, "{value}");
            assert_eq!(check(&format!("SET NAMES {value}"), "names"), None, "{value}");
        }
        for value in ["'bogus'", "''", "'latin11'", "'iso8859-11'", "'utf16'", "'win125'"] {
            assert_eq!(check(&format!("SET client_encoding={value}"), "client_encoding"), Some("22023"), "{value}");
            assert_eq!(check(&format!("SET NAMES {value}"), "names"), Some("22023"), "{value}");
        }
        assert_eq!(check("SET client_encoding = 'MULE_INTERNAL'", "client_encoding"), Some("0A000"));
        for value in [
            "'64MB'", "64", "'4 MB'", "100.7", "'1.5MB'", "'1TB'", "'2097152B'", "'0x100'", "'1e3'", "' 64 '", "'0100'", "63.5", "+64",
        ] {
            assert_eq!(check(&format!("SET LOCAL work_mem = {value}"), "work_mem"), None, "{value}");
        }
        for value in [
            "'abc'", "63", "'63kB'", "'1XB'", "'4mb'", "4.7", "-1", "- 64", "99999999999", "'3TB'", "''", "1, 2", "'64 64'", "'099'", "'.'",
        ] {
            assert_eq!(check(&format!("SET work_mem = {value}"), "work_mem"), Some("22023"), "{value}");
        }
        for value in ["on", "off", "'on'", "'OFF'", "true", "0", "default"] {
            assert_eq!(check(&format!("SET standard_conforming_strings = {value};"), "standard_conforming_strings"), None, "{value}");
        }
        assert_eq!(check("SET standard_conforming_strings TO maybe", "standard_conforming_strings"), Some("22023"));
        assert_eq!(
            refused("SET work_mem TO '63kB'", "work_mem").unwrap().1,
            "63 kB is outside the valid range for parameter \"work_mem\" (64 kB .. 2147483647 kB)"
        );
        assert_eq!(refused("SET work_mem = 'abc'", "work_mem").unwrap().1, "invalid value for parameter \"work_mem\": \"abc\"");
        for (stmt, key) in [("RESET work_mem", "work_mem"), ("SET work_memory = 'x'", "work_memory"), ("SET SESSION work_mem", "work_mem")] {
            assert_eq!(refused(stmt, key), None, "{stmt}");
        }
    }
}
