//! What reads a query or a vector besides matching: `numnode`, `querytree`,
//! `tsquery_phrase`, `ts_rank_cd` and `ts_headline`, each as PostgreSQL's
//! own routine goes about it (`tsrank.c`, `wparser_def.c`), over the words
//! this engine's parser finds.

use super::*;

type Found = [smallvec::SmallVec<[u32; 4]>];

fn read(query: &str) -> Result<Option<Node>, String> {
    parse_query("simple", query)
}

/// `numnode(query)`: its operands and operators.
pub fn query_nodes(query: &str) -> Result<usize, String> {
    fn count(node: &Node) -> usize {
        crate::core::stack_limit::must();
        match node {
            Node::Term(_) | Node::Prefix(_) => 1,
            Node::Not(a) => 1 + count(a),
            Node::And(a, b) | Node::Or(a, b) | Node::Followed(a, b, _) => 1 + count(a) + count(b),
        }
    }
    Ok(read(query)?.as_ref().map_or(0, count))
}

/// `querytree(query)`: the part an index can look up, `T` when a row can
/// match with none of the query's words.
pub fn query_tree(query: &str) -> Result<String, String> {
    fn kept(node: Node) -> Option<Node> {
        crate::core::stack_limit::must();
        match node {
            Node::Term(_) | Node::Prefix(_) => Some(node),
            Node::Not(_) => None,
            // Either side of an OR may be what matched: both are needed.
            Node::Or(a, b) => Some(Node::Or(Box::new(kept(*a)?), Box::new(kept(*b)?))),
            Node::And(a, b) => both(*a, *b, |a, b| Node::And(a, b)),
            Node::Followed(a, b, d) => both(*a, *b, |a, b| Node::Followed(a, b, d)),
        }
    }
    fn both(a: Node, b: Node, joined: impl FnOnce(Box<Node>, Box<Node>) -> Node) -> Option<Node> {
        match (kept(a), kept(b)) {
            (Some(a), Some(b)) => Some(joined(Box::new(a), Box::new(b))),
            (one, other) => one.or(other),
        }
    }
    Ok(match read(query)? {
        None => String::new(),
        Some(node) => kept(node).map_or("T".to_string(), |n| render(&n)),
    })
}

/// `tsquery_phrase(a, b [, distance])`.
pub fn phrase_tsquery(a: &str, b: &str, distance: i64) -> Result<String, String> {
    if !(0..=16384).contains(&distance) {
        return Err("distance in phrase operator must be an integer value between zero and 16384 inclusive".to_string());
    }
    Ok(match (read(a)?, read(b)?) {
        (Some(a), Some(b)) => render(&Node::Followed(Box::new(a), Box::new(b), distance as u16)),
        (one, other) => one.or(other).map(|n| render(&n)).unwrap_or_default(),
    })
}

/// `ts_rank_cd(weights, vector, query, normalization)`: the cover density
/// rank, `calc_rank_cd`. `weights` is D, C, B, A, each above zero.
pub fn ts_rank_cd(weights: [f32; 4], vector: &str, query: &str, method: i32) -> f32 {
    let Some(compiled) = compiled_query(query) else { return 0.0 };
    let inverse = weights.map(|w| 1.0 / w as f64);
    // The query's operands in the document, by position: a position, its
    // class, and the operands there.
    let mut document: Vec<(u32, u8, smallvec::SmallVec<[usize; 2]>)> = Vec::new();
    let (mut size, mut length) = (0usize, 0usize);
    for (lexeme, positions) in vector_entries(vector) {
        size += 1;
        length += positions.len().max(1);
        must_turn(64 + compiled.terms.len() * 4);
        for (at, (term, prefix)) in compiled.terms.iter().enumerate() {
            if *term == *lexeme || (*prefix && lexeme.starts_with(term.as_str())) {
                document.extend(positions.iter().map(|(p, w)| (*p, *w, smallvec::smallvec![at])));
            }
        }
    }
    document.sort();
    document.dedup_by(|later, kept| {
        let same = later.0 == kept.0 && later.1 == kept.1;
        if same {
            kept.2.extend(later.2.drain(..));
        }
        same
    });
    let matches = |range: &[(u32, u8, smallvec::SmallVec<[usize; 2]>)], found: &mut Vec<smallvec::SmallVec<[u32; 4]>>, add: usize| {
        let (p, _, terms) = &range[add];
        terms.iter().for_each(|t| found[*t].push(*p));
        compiled.evaluate(&compiled.root, found)
    };
    let nothing = || vec![smallvec::SmallVec::<[u32; 4]>::new(); compiled.terms.len()];

    let (mut rank, mut distances, mut before, mut covers) = (0.0f64, 0.0f64, 0.0f64, 0usize);
    let mut from = 0;
    while from < document.len() {
        // The least end a cover from here has, then the greatest start one
        // ending there has.
        let mut found = nothing();
        let Some(end) = (from..document.len()).find(|i| matches(&document, &mut found, *i)) else { break };
        let mut found = nothing();
        let Some(begin) = (from..=end).rev().find(|i| matches(&document, &mut found, *i)) else {
            from += 1;
            continue;
        };
        from = begin + 1;
        let (p, q) = (document[begin].0 as i64, document[end].0 as i64);
        let inside = (end - begin) as i64;
        let sum: f64 = document[begin..=end].iter().map(|d| inverse[usize::from(d.1.min(3))]).sum();
        let mut noise = (q - p) - inside;
        if noise < 0 {
            noise = inside / 2;
        }
        rank += (inside + 1) as f64 / sum / (1 + noise) as f64;
        let middle = (q + p) as f64 / 2.0;
        if covers > 0 && middle > before {
            distances += 1.0 / (middle - before);
        }
        before = middle;
        covers += 1;
    }
    if method & 0x01 != 0 && size > 0 {
        rank /= ((length + 1) as f64).ln();
    }
    if method & 0x02 != 0 && length > 0 {
        rank /= length as f64;
    }
    if method & 0x04 != 0 && covers > 0 && distances > 0.0 {
        rank /= covers as f64 / distances;
    }
    if method & 0x08 != 0 && size > 0 {
        rank /= size as f64;
    }
    if method & 0x10 != 0 && size > 0 {
        rank /= ((size + 1) as f64).ln() / 2f64.ln();
    }
    if method & 0x20 != 0 {
        rank /= rank + 1.0;
    }
    rank as f32
}

/// One token of a document being cut to a headline.
struct Token<'a> {
    text: &'a str,
    /// Its position as `to_tsvector` counts words; zero for what is between
    /// two words.
    position: u32,
    /// Which of the query's operands it is.
    terms: smallvec::SmallVec<[usize; 2]>,
    shown: bool,
}

impl Token<'_> {
    fn is_word(&self) -> bool {
        self.position > 0
    }

    fn is_found(&self) -> bool {
        !self.terms.is_empty()
    }

    /// Whether a headline is not to end at it.
    fn ends_badly(&self, short: usize) -> bool {
        let number = self.text.bytes().all(|b| b.is_ascii_digit());
        (!self.is_word() || number || self.text.chars().count() <= short) && !self.is_found()
    }
}

struct Options {
    start: String,
    stop: String,
    between: String,
    least: usize,
    most: usize,
    short: usize,
    fragments: usize,
    all: bool,
}

/// `StartSel=<<, StopSel=>>, MaxWords=20`: names in any case, values bare or
/// in quotes.
fn options(text: &str) -> Result<Options, String> {
    let mut out = Options {
        start: "<b>".into(),
        stop: "</b>".into(),
        between: " ... ".into(),
        least: 15,
        most: 35,
        short: 3,
        fragments: 0,
        all: false,
    };
    let mut rest = text.trim_start();
    while !rest.is_empty() {
        let invalid = || format!("invalid parameter list format: \"{text}\"");
        let (name, after) = rest.split_once('=').ok_or_else(invalid)?;
        let after = after.trim_start();
        let (value, left) = match after.chars().next() {
            Some(q @ ('\'' | '"')) => {
                let (mut value, mut end) = (String::new(), None);
                let mut chars = after.char_indices().skip(1).peekable();
                while let Some((i, c)) = chars.next() {
                    if c != q {
                        value.push(c);
                    } else if chars.peek().is_some_and(|(_, n)| *n == q) {
                        chars.next();
                        value.push(q);
                    } else {
                        end = Some(i + 1);
                        break;
                    }
                }
                (value, &after[end.ok_or_else(invalid)?..])
            }
            _ => {
                let end = after.find(|c: char| c == ',' || c.is_whitespace()).unwrap_or(after.len());
                (after[..end].to_string(), &after[end..])
            }
        };
        let name = name.trim().trim_matches('"').to_ascii_lowercase();
        let number = || value.trim().parse::<i64>().map_err(|_| format!("invalid input syntax for type integer: \"{value}\""));
        match name.as_str() {
            "maxwords" => out.most = number()?.max(0) as usize,
            "minwords" => out.least = number()?.max(0) as usize,
            "shortword" => out.short = usize::try_from(number()?).map_err(|_| "ShortWord must be >= 0")?,
            "maxfragments" => out.fragments = usize::try_from(number()?).map_err(|_| "MaxFragments must be >= 0")?,
            "startsel" => out.start = value,
            "stopsel" => out.stop = value,
            "fragmentdelimiter" => out.between = value,
            "highlightall" => {
                out.all = ["1", "on", "true", "t", "y", "yes"].iter().any(|w| value.eq_ignore_ascii_case(w))
            }
            _ => return Err(format!("unrecognized headline parameter: \"{name}\"")),
        }
        rest = left.trim_start().trim_start_matches(',').trim_start();
    }
    if !out.all {
        if out.least >= out.most {
            return Err("MinWords must be less than MaxWords".to_string());
        }
        if out.least == 0 {
            return Err("MinWords must be positive".to_string());
        }
    }
    Ok(out)
}

/// The document in words and what is between them, cut as [`words`] cuts it.
fn tokens<'a>(configuration: &str, document: &'a str, compiled: Option<&CompiledQuery>) -> Vec<Token<'a>> {
    let config = config(configuration);
    let mut out: Vec<Token<'a>> = Vec::new();
    let mut position = 0;
    let mut push = |range: std::ops::Range<usize>, word: bool| {
        if range.is_empty() {
            return;
        }
        let text = &document[range];
        let mut terms = smallvec::SmallVec::new();
        if word {
            position += 1;
            if let Some(compiled) = compiled
                && let Some(lexeme) = config.lexeme(text)
            {
                must_turn(256 + compiled.terms.len() * 4);
                for (at, (term, prefix)) in compiled.terms.iter().enumerate() {
                    if *term == lexeme || (*prefix && lexeme.starts_with(term.as_str())) {
                        terms.push(at);
                    }
                }
            }
        }
        out.push(Token { text, position: if word { position } else { 0 }, terms, shown: false });
    };
    let (mut start, mut in_word) = (0, false);
    for (i, c) in document.char_indices() {
        let part_of_word = config.word_char(c, in_word);
        if part_of_word != in_word {
            push(start..i, in_word);
            (start, in_word) = (i, part_of_word);
        }
    }
    push(start..document.len(), in_word);
    out
}

/// Where each part of the query that has to be there is: its last position
/// and how far before that it begins (`TS_execute_locations`). `None` when
/// the document does not match.
fn locations(compiled: &CompiledQuery, node: &CNode, found: &Found) -> Option<Vec<Vec<(u32, u32)>>> {
    crate::core::stack_limit::must();
    match node {
        CNode::Term(at) => (!found[*at].is_empty()).then(|| vec![found[*at].iter().map(|p| (*p, 0)).collect()]),
        CNode::Not(inner) => locations(compiled, inner, found).is_none().then(Vec::new),
        CNode::And(a, b) => {
            let mut both = locations(compiled, a, found)?;
            both.extend(locations(compiled, b, found)?);
            Some(both)
        }
        CNode::Or(a, b) => match (locations(compiled, a, found), locations(compiled, b, found)) {
            (None, None) => None,
            (Some(one), None) | (None, Some(one)) => Some(one),
            (Some(one), Some(other)) if one.is_empty() || other.is_empty() => Some(if one.is_empty() { other } else { one }),
            (Some(one), Some(other)) => Some(
                one.iter()
                    .flat_map(|x| {
                        other.iter().map(move |y| {
                            must_turn(64 + (x.len() + y.len()) * 16);
                            let mut all: Vec<(u32, u32)> = x.iter().chain(y).copied().collect();
                            all.sort();
                            all.dedup_by_key(|(p, _)| *p);
                            all
                        })
                    })
                    .collect(),
            ),
        },
        CNode::Followed(..) => {
            let mut spans: Vec<(u32, u32)> = compiled.spans(node, found)?.into_iter().map(|(a, b)| (b, b - a)).collect();
            spans.sort();
            (!spans.is_empty()).then(|| vec![spans])
        }
    }
}

/// The next range of tokens, from word `next` on, that the query matches and
/// nothing shorter starting there does: `hlCover`.
fn cover(tokens: &[Token], compiled: &CompiledQuery, parts: &[Vec<(u32, u32)>], next: &mut u32) -> Option<(usize, usize)> {
    let mut from = *next;
    loop {
        // Each goes over the document, and there may be one for every word.
        must_turn(64 + tokens.len() + parts.iter().map(Vec::len).sum::<usize>());
        let mut end = None;
        for part in parts {
            let first = part.iter().map(|(p, _)| *p).find(|p| *p >= from)?;
            end = end.max(Some(first));
        }
        let end = end?;
        let begin = parts
            .iter()
            .map(|part| part.iter().rev().map(|(p, width)| p - width).find(|p| *p <= end).unwrap_or(0))
            .min()
            .unwrap_or(0)
            .max(from);
        if begin <= end {
            let first = tokens.iter().position(|t| t.is_found() && t.position >= begin);
            let last = tokens.iter().rposition(|t| t.is_found() && t.position <= end);
            if let (Some(first), Some(last)) = (first, last) {
                if first <= last {
                    let mut found = vec![smallvec::SmallVec::<[u32; 4]>::new(); compiled.terms.len()];
                    for t in &tokens[first..=last] {
                        t.terms.iter().for_each(|at| found[*at].push(t.position));
                    }
                    if compiled.evaluate(&compiled.root, &found) {
                        *next = begin + 1;
                        return Some((first, last));
                    }
                }
            }
        }
        from = begin + 1;
    }
}

/// `ts_headline([config,] document, query [, options])`.
pub fn headline(configuration: &str, document: &str, query: &str, given: &str) -> Result<String, String> {
    let o = options(given)?;
    let compiled = compiled_query(query);
    let mut tokens = tokens(configuration, document, compiled.as_deref());
    let mut parts = Vec::new();
    if let Some(compiled) = &compiled {
        let mut found = vec![smallvec::SmallVec::<[u32; 4]>::new(); compiled.terms.len()];
        for t in &tokens {
            t.terms.iter().for_each(|at| found[*at].push(t.position));
        }
        parts = locations(compiled, &compiled.root, &found).unwrap_or_default();
    }
    if o.all {
        tokens.iter_mut().for_each(|t| t.shown = true);
    } else if let (Some(compiled), true) = (&compiled, o.fragments > 0) {
        fragments(&mut tokens, compiled, &parts, &o);
    } else {
        let (from, to) = one_headline(&tokens, compiled.as_deref(), &parts, &o);
        tokens.iter_mut().take(to).skip(from).for_each(|t| t.shown = true);
    }
    let mut out = String::new();
    let (mut inside, mut pieces) = (false, 0);
    for t in &tokens {
        if !t.shown {
            inside = false;
            continue;
        }
        if !inside {
            inside = true;
            pieces += 1;
            if pieces > 1 {
                out.push_str(&o.between);
            }
        }
        if t.is_found() {
            out.push_str(&o.start);
            out.push_str(t.text);
            out.push_str(&o.stop);
        } else {
            out.push_str(t.text);
        }
    }
    Ok(out)
}

/// The tokens of the document's first `words` words.
fn opening(tokens: &[Token], words: usize) -> (usize, usize) {
    let (mut seen, mut end) = (0, 0);
    for (i, t) in tokens.iter().enumerate() {
        if seen >= words {
            break;
        }
        seen += t.is_word() as usize;
        end = i + 1;
    }
    (0, end)
}

/// `mark_hl_words`: the one best run of words, its end exclusive.
fn one_headline(tokens: &[Token], compiled: Option<&CompiledQuery>, parts: &[Vec<(u32, u32)>], o: &Options) -> (usize, usize) {
    let bad = |i: usize| tokens[i].ends_badly(o.short);
    // Whether it holds its cover, how many found words, and its ends.
    let mut best: Option<(bool, usize, usize, usize)> = None;
    let mut next = 0;
    while let Some((p, q)) = compiled.and_then(|c| cover(tokens, c, parts, &mut next)) {
        let (mut words, mut found, mut begin, mut end) = (0usize, 0usize, p, p);
        let mut i = p;
        while i <= q && words < o.most {
            words += tokens[i].is_word() as usize;
            found += tokens[i].is_found() as usize;
            end = i;
            i += 1;
        }
        if words < o.most {
            // Forward until it is full, or long enough and ending well.
            i -= 1;
            while i < tokens.len() && words < o.most {
                if i != q {
                    words += tokens[i].is_word() as usize;
                    found += tokens[i].is_found() as usize;
                }
                end = i;
                if !bad(i) && words >= o.least {
                    break;
                }
                i += 1;
            }
            if words < o.least {
                // The document ended first: backward.
                let mut at = p;
                while at > 0 {
                    at -= 1;
                    words += tokens[at].is_word() as usize;
                    found += tokens[at].is_found() as usize;
                    if words >= o.most || (!bad(at) && words >= o.least) {
                        break;
                    }
                }
                begin = at;
            }
        } else {
            let mut at = i.min(q);
            while words > o.least && bad(at) {
                words -= tokens[at].is_word() as usize;
                found -= tokens[at].is_found() as usize;
                at -= 1;
                end = at;
            }
        }
        let whole = begin <= p && end >= q;
        let better = best.is_none_or(|(had_whole, had_found, _, had_end)| {
            (whole, found) > (had_whole, had_found) || ((whole, found) == (had_whole, had_found) && !bad(end) && bad(had_end))
        });
        if better {
            best = Some((whole, found, begin, end));
        }
    }
    best.map_or_else(|| opening(tokens, o.least), |(_, _, begin, end)| (begin, end + 1))
}

/// `mark_hl_fragments`: up to `MaxFragments` runs, the ones with most found
/// words first, each stretched on both sides.
fn fragments(tokens: &mut [Token], compiled: &CompiledQuery, parts: &[Vec<(u32, u32)>], o: &Options) {
    struct Piece {
        begin: usize,
        end: usize,
        words: usize,
        found: usize,
        done: bool,
    }
    let mut pieces: Vec<Piece> = Vec::new();
    let mut next = 0;
    while let Some((p, q)) = cover(tokens, compiled, parts, &mut next) {
        must_turn(q.saturating_sub(p) * 8);
        // A long cover in pieces of at most `MaxWords`, each beginning and
        // ending at a found word.
        let mut begin = p;
        while begin <= q {
            begin = (begin..=q).find(|i| tokens[*i].is_found()).unwrap_or(q);
            let (mut words, mut found, mut i) = (0, 0, begin);
            while i <= q && words < o.most {
                words += tokens[i].is_word() as usize;
                found += tokens[i].is_found() as usize;
                i += 1;
            }
            let mut end = q;
            if q > i {
                end = i;
                while end > begin && !tokens[end].is_found() {
                    words -= tokens[end].is_word() as usize;
                    end -= 1;
                }
            }
            pieces.push(Piece { begin, end, words, found, done: false });
            begin = end + 1;
        }
    }
    let mut any = false;
    for _ in 0..o.fragments {
        must_turn(64 + pieces.len() * 4);
        let mut best: Option<usize> = None;
        let (mut most, mut fewest) = (0, usize::MAX);
        for (i, piece) in pieces.iter().enumerate().filter(|(_, p)| !p.done) {
            if most < piece.found || (most == piece.found && fewest > piece.words) {
                (most, fewest, best) = (piece.found, piece.words, Some(i));
            }
        }
        let Some(best) = best else { break };
        let (mut begin, mut end, mut words) = (pieces[best].begin, pieces[best].end, pieces[best].words);
        if words < o.most {
            let room = (o.most - words) / 2;
            let (mut at, mut taken) = (begin, 0);
            while at > 0 && taken < room && !tokens[at - 1].shown {
                at -= 1;
                let word = tokens[at].is_word() as usize;
                words += word;
                taken += word;
            }
            while at < begin && tokens[at].ends_badly(o.short) {
                words -= tokens[at].is_word() as usize;
                at += 1;
            }
            begin = at;
            let mut at = end;
            while at + 1 < tokens.len() && words < o.most && !tokens[at + 1].shown {
                at += 1;
                words += tokens[at].is_word() as usize;
            }
            while at > end && tokens[at].ends_badly(o.short) {
                at -= 1;
            }
            end = at;
        }
        tokens[begin..=end].iter_mut().for_each(|t| t.shown = true);
        any = true;
        for piece in &mut pieces {
            if piece.begin <= end && piece.end >= begin {
                piece.done = true;
            }
        }
        pieces[best].done = true;
    }
    if !any {
        let (from, to) = opening(tokens, o.least);
        tokens[from..to].iter_mut().for_each(|t| t.shown = true);
    }
}
