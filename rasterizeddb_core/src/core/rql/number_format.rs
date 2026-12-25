//! `to_char(number, template)`: PostgreSQL's `NUM_processor` (formatting.c),
//! whose answers it gives for every template but `EEEE`
//! (`pg_functions::to_char_scientific`). The currency sign of `L` is that of
//! the `C` locale, a space.

/// The patterns, the longer before those they begin with; each is known all
/// in capitals or all in small letters.
const PATTERNS: [(&str, Key); 19] = [
    ("FM", Key::Fill),
    ("MI", Key::Minus),
    ("PL", Key::Plus),
    ("PR", Key::Brackets),
    ("RN", Key::Roman),
    ("SG", Key::EitherSign),
    ("SP", Key::Nothing),
    ("TH", Key::Ordinal),
    (",", Key::Group),
    (".", Key::Point),
    ("0", Key::Zero),
    ("9", Key::Digit),
    ("B", Key::Nothing),
    ("C", Key::Nothing),
    ("D", Key::Point),
    ("G", Key::Group),
    ("L", Key::Currency),
    ("S", Key::Sign),
    ("V", Key::Shift),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Key {
    Fill,
    Minus,
    Plus,
    Brackets,
    Roman,
    EitherSign,
    Ordinal,
    Group,
    Point,
    Zero,
    Digit,
    Currency,
    Sign,
    Shift,
    Nothing,
}

enum Node {
    Pattern { key: Key, small: bool },
    Text(char),
}

fn nodes(template: &str) -> Vec<Node> {
    let mut out = Vec::new();
    let mut rest = template;
    'next: while let Some(first) = rest.chars().next() {
        for (word, key) in PATTERNS {
            let Some(head) = rest.get(..word.len()) else { continue };
            let small = head != word;
            if !small || (head.eq_ignore_ascii_case(word) && !head.bytes().any(|b| b.is_ascii_uppercase())) {
                out.push(Node::Pattern { key, small });
                rest = &rest[word.len()..];
                continue 'next;
            }
        }
        if first == '"' {
            // To the closing quote; a backslash keeps what follows it.
            let mut chars = rest[1..].char_indices();
            let mut end = rest.len();
            while let Some((at, c)) = chars.next() {
                match c {
                    '"' => {
                        end = at + 2;
                        break;
                    }
                    '\\' => out.push(Node::Text(chars.next().map_or('\\', |(_, c)| c))),
                    c => out.push(Node::Text(c)),
                }
            }
            rest = &rest[end..];
        } else if rest.starts_with("\\\"") {
            out.push(Node::Text('"'));
            rest = &rest[2..];
        } else {
            out.push(Node::Text(first));
            rest = &rest[first.len_utf8()..];
        }
    }
    out
}

/// Where the sign of `S` is written.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    Before,
    After,
}

/// What a template asks for (`NUMDesc`).
#[derive(Default)]
struct Shape {
    pre: usize,
    post: usize,
    /// The digits after `V`.
    shift: usize,
    /// The first and the last digit that a `0` stands for.
    zero_from: Option<usize>,
    zero_to: usize,
    pre_at_sign: usize,
    sign: Option<Place>,
    fill: bool,
    point: bool,
    minus: bool,
    plus: bool,
    brackets: bool,
    roman: bool,
    shifted: bool,
}

fn refused(what: &str) -> String {
    format!("42601: {what}")
}

fn shape_of(nodes: &[Node]) -> Result<Shape, String> {
    let mut s = Shape::default();
    let mut other = false;
    for node in nodes {
        let Node::Pattern { key, .. } = node else { continue };
        other |= !matches!(key, Key::Fill | Key::Roman | Key::Ordinal | Key::Currency | Key::Group | Key::Digit | Key::Nothing);
        match key {
            Key::Digit | Key::Zero => {
                if s.brackets {
                    let digit = if *key == Key::Zero { '0' } else { '9' };
                    return Err(refused(&format!("\"{digit}\" must be ahead of \"PR\"")));
                }
                if *key == Key::Zero && s.zero_from.is_none() && !s.point {
                    s.zero_from = Some(s.pre);
                }
                match key {
                    Key::Digit if s.shifted => s.shift += 1,
                    _ if s.point => s.post += 1,
                    _ => s.pre += 1,
                }
                if *key == Key::Zero {
                    s.zero_to = s.pre + s.post;
                }
            }
            Key::Point => {
                if s.point {
                    return Err(refused("multiple decimal points"));
                }
                if s.shifted {
                    return Err(refused("cannot use \"V\" and decimal point together"));
                }
                s.point = true;
            }
            Key::Shift => {
                if s.point {
                    return Err(refused("cannot use \"V\" and decimal point together"));
                }
                s.shifted = true;
            }
            Key::Sign => {
                if s.sign.is_some() {
                    return Err(refused("cannot use \"S\" twice"));
                }
                if s.plus || s.minus || s.brackets {
                    return Err(refused("cannot use \"S\" and \"PL\"/\"MI\"/\"SG\"/\"PR\" together"));
                }
                s.pre_at_sign = s.pre;
                s.sign = Some(if s.point { Place::After } else { Place::Before });
            }
            Key::Minus | Key::Plus | Key::EitherSign => {
                if s.sign.is_some() {
                    let word = match key {
                        Key::Minus => "MI",
                        Key::Plus => "PL",
                        _ => "SG",
                    };
                    return Err(refused(&format!("cannot use \"S\" and \"{word}\" together")));
                }
                s.minus |= *key != Key::Plus;
                s.plus |= *key != Key::Minus;
            }
            Key::Brackets => {
                if s.sign.is_some() || s.plus || s.minus {
                    return Err(refused("cannot use \"PR\" and \"S\"/\"PL\"/\"MI\"/\"SG\" together"));
                }
                s.brackets = true;
            }
            Key::Roman => {
                if s.roman {
                    return Err(refused("cannot use \"RN\" twice"));
                }
                s.roman = true;
            }
            Key::Fill => s.fill = true,
            Key::Ordinal | Key::Group | Key::Currency | Key::Nothing => {}
        }
    }
    if s.roman && other {
        return Err(refused("\"RN\" is incompatible with other formats"));
    }
    Ok(s)
}

/// The number a template is given.
pub(crate) enum Number {
    /// As its plain decimal text, `-12.50`.
    Exact(String),
    /// With the digits a float of its type is sure of (15 or 6).
    Float(f64, usize),
}

/// The decimal `text` times ten to the `shift`, rounded half away from zero
/// to `places`: whether it is below zero, and its digits.
fn rounded(text: &str, shift: usize, places: usize) -> (bool, String) {
    let (negative, text) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (whole, frac) = text.split_once('.').unwrap_or((text, ""));
    let mut digits: Vec<u8> = whole.bytes().chain(frac.bytes()).collect();
    let keep = whole.len() + shift + places;
    let up = digits.get(keep).is_some_and(|d| *d >= b'5');
    digits.resize(keep, b'0');
    if up {
        let nines = digits.iter().rev().take_while(|d| **d == b'9').count();
        let at = digits.len() - nines;
        digits[at..].fill(b'0');
        match at.checked_sub(1) {
            Some(at) => digits[at] += 1,
            None => digits.insert(0, b'1'),
        }
    }
    let negative = negative && digits.iter().any(|d| *d != b'0');
    let whole = digits.len() - places;
    let zeros = digits[..whole].iter().take_while(|d| **d == b'0').count().min(whole.saturating_sub(1));
    let mut shown: String = digits[zeros..].iter().map(|d| char::from(*d)).collect();
    if shown.len() == places {
        shown.insert(0, '0');
    }
    if places > 0 {
        shown.insert(shown.len() - places, '.');
    }
    (negative, shown)
}

fn roman(mut n: u32) -> String {
    const LETTERS: [(u32, &str); 13] = [
        (1000, "M"),
        (900, "CM"),
        (500, "D"),
        (400, "CD"),
        (100, "C"),
        (90, "XC"),
        (50, "L"),
        (40, "XL"),
        (10, "X"),
        (9, "IX"),
        (5, "V"),
        (4, "IV"),
        (1, "I"),
    ];
    let mut out = String::new();
    for (value, letters) in LETTERS {
        while n >= value {
            out.push_str(letters);
            n -= value;
        }
    }
    out
}

pub(crate) fn to_char(number: &Number, template: &str) -> Result<String, String> {
    let nodes = nodes(template);
    let mut s = shape_of(&nodes)?;
    if s.roman {
        let whole = match number {
            Number::Exact(text) => rounded(text, 0, 0),
            Number::Float(v, _) => (*v < 0.0, format!("{:.0}", v.abs())),
        };
        let shown = match whole.1.parse::<u32>() {
            Ok(n @ 1..=3999) if !whole.0 => roman(n),
            _ => "#".repeat(15),
        };
        let mut out = String::new();
        for node in &nodes {
            match node {
                Node::Text(c) => out.push(*c),
                Node::Pattern { key: Key::Roman, small } => {
                    let shown = if *small { shown.to_ascii_lowercase() } else { shown.clone() };
                    out.push_str(&if s.fill { shown } else { format!("{shown:>15}") });
                }
                // Before the number's first digit, as it always is here.
                Node::Pattern { key: Key::Currency, .. } => out.push(' '),
                Node::Pattern { key: Key::Group, .. } if !s.fill => out.push(' '),
                _ => {}
            }
        }
        return Ok(out);
    }
    let (negative, digits) = match number {
        Number::Exact(text) => rounded(text, s.shift, s.post),
        Number::Float(v, sure) => {
            let v = v * 10f64.powi(s.shift as i32);
            let whole = if v.is_finite() { format!("{:.0}", v.abs()).len() } else { 3 };
            s.post = s.post.min(sure.saturating_sub(whole));
            let shown = match v {
                v if v.is_nan() => "NaN".to_string(),
                v if v.is_infinite() => "Infinity".to_string(),
                v => format!("{:.*}", s.post, v.abs()),
            };
            (v.is_sign_negative() && !v.is_nan(), shown)
        }
    };
    s.pre += s.shift;
    let whole = digits.find('.').unwrap_or(digits.len());
    let digits = if whole > s.pre { format!("{}.{}", "#".repeat(s.pre), "#".repeat(s.post)) } else { digits };
    let mut w = Writer::new(&s, negative, digits.into_bytes(), s.pre.saturating_sub(whole));
    for node in &nodes {
        match node {
            Node::Text(c) => w.out.push(*c),
            Node::Pattern { key, small } => w.pattern(*key, *small)?,
        }
    }
    // A digit past the number's end ends the text (`999.S`).
    if let Some(end) = w.out.find('\0') {
        w.out.truncate(end);
    }
    Ok(w.out)
}

/// The number as it is written out (`NUMProc`).
struct Writer<'s> {
    s: &'s Shape,
    out: String,
    negative: bool,
    digits: Vec<u8>,
    /// The next of `digits`.
    next: usize,
    /// The digit patterns before the number's first digit.
    spaces: usize,
    /// The digit patterns, and those written.
    count: usize,
    current: usize,
    sign_written: bool,
    sign: Option<Place>,
    brackets: bool,
    /// The last digit that `FM` keeps.
    last: Option<usize>,
    in_number: bool,
}

impl<'s> Writer<'s> {
    fn new(s: &'s Shape, negative: bool, digits: Vec<u8>, spaces: usize) -> Self {
        let mut sign = s.sign;
        let mut brackets = s.brackets;
        let sign_written = if s.plus || s.minus {
            s.minus
        } else {
            if sign == Some(Place::Before) && s.pre == s.pre_at_sign {
                sign = Some(Place::After);
            }
            brackets &= negative || !s.fill;
            !negative && s.fill && sign.is_none()
        };
        let last = match digits.iter().position(|d| *d == b'.') {
            Some(point) if s.fill && s.point => {
                let last = digits.iter().rposition(|d| *d != b'0').map_or(point, |at| at.max(point));
                Some(if s.zero_to > spaces { last.max((digits.len() - 1).min(s.zero_to - spaces)) } else { last })
            }
            _ => None,
        };
        let count = (s.post + s.pre + usize::from(!sign_written && spaces == 0)).saturating_sub(1);
        Writer { s, out: String::new(), negative, digits, next: 0, spaces, count, current: 0, sign_written, sign, brackets, last, in_number: false }
    }

    /// A zero before the point that no `0` asks for.
    fn is_leading_zero(&self) -> bool {
        self.s.zero_from.is_none() && self.next == 0 && self.digits.first() == Some(&b'0') && self.s.post != 0
    }

    fn sign_text(&self) -> char {
        if self.negative { '-' } else { '+' }
    }

    fn digit(&mut self, key: Key) {
        let s = self.s;
        self.in_number = false;
        let ends_at_point = self.last.is_some_and(|at| self.digits.get(at) == Some(&b'.'));
        if !self.sign_written
            && (self.current >= self.spaces || s.zero_from == Some(self.current))
            && (!self.is_leading_zero() || ends_at_point)
        {
            match self.sign {
                Some(Place::Before) => {
                    self.out.push(self.sign_text());
                    self.sign_written = true;
                }
                Some(Place::After) => {}
                None => {
                    match (self.brackets, self.negative) {
                        (true, true) => self.out.push('<'),
                        (true, false) => self.out.push(' '),
                        (false, true) => self.out.push('-'),
                        (false, false) if !s.fill => self.out.push(' '),
                        (false, false) => {}
                    }
                    self.sign_written = true;
                }
            }
        }
        if self.current < self.spaces {
            if s.zero_from.is_some_and(|from| from <= self.current) {
                self.out.push('0');
                self.in_number = true;
            } else if !s.fill {
                self.out.push(' ');
            }
        } else {
            match self.digits.get(self.next) {
                Some(b'.') => self.out.push('.'),
                _ if self.last.is_some_and(|last| self.next > last) && key != Key::Zero => {}
                _ if self.is_leading_zero() => match s.fill {
                    false => self.out.push(' '),
                    true if ends_at_point => self.out.push('0'),
                    true => {}
                },
                digit => {
                    self.out.push(digit.map_or('\0', |d| char::from(*d)));
                    self.in_number = true;
                }
            }
            if self.next < self.digits.len() {
                self.next += 1;
            }
        }
        let end = match self.last {
            Some(last) if last == self.next => self.current,
            _ => self.count + usize::from(self.spaces > 0) + usize::from(s.point),
        };
        if self.current + 1 == end {
            if self.sign_written && self.brackets {
                self.out.push(if self.negative { '>' } else { ' ' });
            } else if self.sign == Some(Place::After) {
                self.out.push(self.sign_text());
            }
        }
        self.current += 1;
    }

    fn pattern(&mut self, key: Key, small: bool) -> Result<(), String> {
        let fill = self.s.fill;
        match key {
            Key::Digit | Key::Zero | Key::Point => self.digit(key),
            Key::Group if self.in_number => self.out.push(','),
            Key::Minus if self.negative => self.out.push('-'),
            Key::Plus if !self.negative => self.out.push('+'),
            Key::Group | Key::Minus | Key::Plus if !fill => self.out.push(' '),
            Key::EitherSign => self.out.push(self.sign_text()),
            Key::Currency => self.out.push(' '),
            Key::Ordinal => {
                if self.digits.first() == Some(&b'#') || self.negative || self.s.point {
                    return Ok(());
                }
                let n = self.digits.len();
                let suffix = match (self.digits[n - 1], n > 1 && self.digits[n - 2] == b'1') {
                    (d, _) if !d.is_ascii_digit() => {
                        return Err(format!("22P02: \"{}\" is not a number", String::from_utf8_lossy(&self.digits)));
                    }
                    (b'1', false) => "ST",
                    (b'2', false) => "ND",
                    (b'3', false) => "RD",
                    _ => "TH",
                };
                self.out.push_str(&if small { suffix.to_ascii_lowercase() } else { suffix.to_string() });
            }
            _ => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// PostgreSQL 18's answers, `!` before an error's.
    #[test]
    fn a_template_is_followed_as_postgresql_follows_it() {
        let mut wrong = Vec::new();
        let mut check = |number: Number, given: &str, template: &str, expected: &str| {
            let here = to_char(&number, template).unwrap_or_else(|e| format!("!{}", e.split_once(": ").map_or("", |e| e.1)));
            if here != expected {
                wrong.push(format!("{given} {template:?}: PostgreSQL {expected:?}, here {here:?}"));
            }
        };
        for (number, template, expected) in [
            ("-5", "S999", "  -5"),
            ("0", "S999", "  +0"),
            ("123.456", "S999", "+123"),
            ("-5", "999S", "  5-"),
            ("0", "999S", "  0+"),
            ("123.456", "999S", "123+"),
            ("-5", "999MI", "  5-"),
            ("0", "999MI", "  0 "),
            ("123.456", "999MI", "123 "),
            ("-5", "MI999", "-  5"),
            ("0", "MI999", "   0"),
            ("123.456", "MI999", " 123"),
            ("-5", "999PR", "  <5>"),
            ("0", "999PR", "   0 "),
            ("123.456", "999PR", " 123 "),
            ("-5", "FM999PR", "<5>"),
            ("0", "FM999PR", "0"),
            ("123.456", "FM999PR", "123"),
            ("-5", "SG999", "-  5"),
            ("0", "SG999", "+  0"),
            ("123.456", "SG999", "+123"),
            ("-5", "PL999", "   -5"),
            ("0", "PL999", "+   0"),
            ("123.456", "PL999", "+ 123"),
            ("-5", "999.99S", "  5.00-"),
            ("0", "999.99S", "   .00+"),
            ("123.456", "999.99S", "123.46+"),
            ("-5", "FM990.00\"%\"", "-5.00%"),
            ("0", "FM990.00\"%\"", "0.00%"),
            ("123.456", "FM990.00\"%\"", "123.46%"),
            ("-5", "0009", "-0005"),
            ("0", "0009", " 0000"),
            ("123.456", "0009", " 0123"),
            ("-5", "999V99", "  -500"),
            ("0", "999V99", "     0"),
            ("123.456", "999V99", " 12346"),
            ("1234567.891", "$9,999,999.99", "$ 1,234,567.89"),
            ("-0.5", "$9,999,999.99", "$         -.50"),
            ("1234567.891", "FM9,999,999.00", "1,234,567.89"),
            ("-0.5", "FM9,999,999.00", "-.50"),
            ("1234567.891", "9G999G999D99S", "1,234,567.89+"),
            ("-0.5", "9G999G999D99S", "         .50-"),
            ("1234567.891", "FMS9,999,999.0", "+1,234,567.9"),
            ("-0.5", "FMS9,999,999.0", "-.5"),
            ("1234567.891", "(99)", "( ##)"),
            ("-0.5", "(99)", "( -1)"),
            ("1234567.891", "S.99", ".##+"),
            ("-0.5", "S.99", ".##-"),
            ("1234567.891", "L9999999", "  1234568"),
            ("-0.5", "L9999999", "       -1"),
            ("1234567.891", "999.S", "###.+"),
            ("-0.5", "999.S", "  1"),
            ("1", "999th", "   1st"),
            ("112", "999th", " 112th"),
            ("23", "999th", "  23rd"),
            ("-3", "999th", "  -3"),
            ("1", "FM999TH", "1ST"),
            ("112", "FM999TH", "112TH"),
            ("23", "FM999TH", "23RD"),
            ("-3", "FM999TH", "-3"),
            ("1", "9.9th", " 1.0"),
            ("112", "9.9th", " #.#"),
            ("23", "9.9th", " #.#"),
            ("-3", "9.9th", "-3.0"),
            ("1994", "RN", "        MCMXCIV"),
            ("0", "RN", "###############"),
            ("4000", "RN", "###############"),
            ("1994", "FMRN", "MCMXCIV"),
            ("0", "FMRN", "###############"),
            ("4000", "FMRN", "###############"),
            ("1994", "rn", "        mcmxciv"),
            ("0", "rn", "###############"),
            ("4000", "rn", "###############"),
            ("12", "9\"a\\\"b\" 9", " 1a\"b 2"),
            ("12", "99x99 €", "  x 12 €"),
            ("12", "Fm99", "Fm 12"),
            ("12", "sp99", " 12"),
            ("12", "", ""),
            ("12", "PR9", "!\"9\" must be ahead of \"PR\""),
            ("12", "9.9.9", "!multiple decimal points"),
            ("12", "SS9", "!cannot use \"S\" twice"),
            ("12", "S9MI", "!cannot use \"S\" and \"MI\" together"),
            ("12", "RN9.", "!\"RN\" is incompatible with other formats"),
            ("12", "RNRN", "!cannot use \"RN\" twice"),
            ("12", "9V.9", "!cannot use \"V\" and decimal point together"),
            ("12", "S9PR", "!cannot use \"PR\" and \"S\"/\"PL\"/\"MI\"/\"SG\" together"),
            ("12", "99VS9", "+120"),
            ("12", "FMTH", "!\".\" is not a number"),
        ] {
            check(Number::Exact(number.to_string()), number, template, expected);
        }
        for (number, sure, template, expected) in [
            (1e15, 15, "9999999999999999.99", " 1000000000000000"),
            (2.5, 15, "9", " 2"),
            (-0.004, 15, "0.00", "-0.00"),
            (f64::from(0.1f32), 6, "0.999999999", " 0.10000"),
            (f64::NAN, 15, "9999", "  NaN"),
            (1.5, 15, "9V9", " 15"),
        ] {
            check(Number::Float(number, sure), &number.to_string(), template, expected);
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }
}
