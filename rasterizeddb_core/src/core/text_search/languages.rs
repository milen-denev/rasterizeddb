//! The text search configurations: `english`, `simple`, and PostgreSQL's
//! other languages.
//!
//! `english` is this engine's own ([`super::stem`], checked against
//! PostgreSQL 17 word by word) and its word splitter is the one every
//! `english` and `simple` index on disk was built with; neither changes here.
//! The others stem with Snowball's generated stemmers (the `frostem` crate)
//! and drop PostgreSQL 17's stop words (`stop/*.stop`, its
//! `src/backend/snowball/stopwords`; a language without a file has none
//! there either).
//!
//! # Where a language differs from PostgreSQL 17
//!
//! PostgreSQL 17 carries Snowball 2.2 and the crate a later one, whose
//! stemmers of some languages (German, French, Italian, …) were improved
//! since: a stem printed here can differ from the one PostgreSQL 17 prints.
//! Documents and queries go through the same stemmer, so what matters is not
//! the spelling but that both agree. `dutch` is Snowball's older stemmer
//! (`dutch_porter` now), the one PostgreSQL 17 has under that name.

use std::sync::LazyLock;

use frostem::{Algorithm, Stemmer};

/// One text search configuration. The number is persisted, in an index's
/// declaration ([`Config::method_code`]) and its shape: never reused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Config(u8);

/// PostgreSQL's languages but `english`, in its order, which is the order
/// their numbers were given in: a new one goes at the end.
const LANGUAGES: [(&str, Algorithm, &str); 27] = [
    ("arabic", Algorithm::Arabic, ""),
    ("armenian", Algorithm::Armenian, ""),
    ("basque", Algorithm::Basque, ""),
    ("catalan", Algorithm::Catalan, ""),
    ("danish", Algorithm::Danish, include_str!("stop/danish.stop")),
    ("dutch", Algorithm::DutchPorter, include_str!("stop/dutch.stop")),
    ("finnish", Algorithm::Finnish, include_str!("stop/finnish.stop")),
    ("french", Algorithm::French, include_str!("stop/french.stop")),
    ("german", Algorithm::German, include_str!("stop/german.stop")),
    ("greek", Algorithm::Greek, ""),
    ("hindi", Algorithm::Hindi, ""),
    ("hungarian", Algorithm::Hungarian, include_str!("stop/hungarian.stop")),
    ("indonesian", Algorithm::Indonesian, ""),
    ("irish", Algorithm::Irish, ""),
    ("italian", Algorithm::Italian, include_str!("stop/italian.stop")),
    ("lithuanian", Algorithm::Lithuanian, ""),
    ("nepali", Algorithm::Nepali, include_str!("stop/nepali.stop")),
    ("norwegian", Algorithm::Norwegian, include_str!("stop/norwegian.stop")),
    ("portuguese", Algorithm::Portuguese, include_str!("stop/portuguese.stop")),
    ("romanian", Algorithm::Romanian, ""),
    ("russian", Algorithm::Russian, include_str!("stop/russian.stop")),
    ("serbian", Algorithm::Serbian, ""),
    ("spanish", Algorithm::Spanish, include_str!("stop/spanish.stop")),
    ("swedish", Algorithm::Swedish, include_str!("stop/swedish.stop")),
    ("tamil", Algorithm::Tamil, ""),
    ("turkish", Algorithm::Turkish, include_str!("stop/turkish.stop")),
    ("yiddish", Algorithm::Yiddish, ""),
];

/// The number of the first of [`LANGUAGES`].
const FIRST: u8 = 2;

/// Their stop words, read once.
static STOPS: LazyLock<Vec<ahash::HashSet<&'static str>>> = LazyLock::new(|| {
    LANGUAGES.iter().map(|(_, _, list)| list.lines().map(str::trim).filter(|w| !w.is_empty()).collect()).collect()
});

/// How a document in one of [`LANGUAGES`] becomes lexemes: part of a
/// persisted index's shape, as [`super::INDEX_DERIVE_VERSION`] is for
/// `english` and `simple`. Bump it with anything that moves one lexeme of
/// any of them, a newer `frostem` included (`language_lexemes_are_frozen`).
pub const LANGUAGE_DERIVE_VERSION: u32 = 1;

/// PostgreSQL leaves a longer word as it is: it is not one of a language,
/// and some stemmers take quadratic time.
const MAX_STEMMED: usize = 1000;

impl Config {
    pub const ENGLISH: Config = Config(0);
    pub const SIMPLE: Config = Config(1);

    /// `english` or `simple`: what a `search_text` column can have.
    pub fn basic(simple: bool) -> Config {
        if simple { Config::SIMPLE } else { Config::ENGLISH }
    }

    /// Every configuration, as `pg_ts_config` lists them: by name, with
    /// PostgreSQL's oids (a fixed one for `simple`; `initdb` numbers the
    /// languages' dictionaries and configurations alternately).
    pub fn all() -> Vec<(i64, &'static str)> {
        let mut names: Vec<&'static str> = LANGUAGES.iter().map(|l| l.0).chain(["english"]).collect();
        names.sort_unstable();
        let english = names.iter().position(|n| *n == "english").expect("just added") as i64;
        let mut out = vec![(3748, "simple")];
        out.extend(names.into_iter().enumerate().map(|(i, n)| (13241 + 2 * (i as i64 - english), n)));
        out
    }

    /// The configuration called `name`: in any case, alone or after
    /// `pg_catalog.`. `None` when there is none.
    pub fn named(name: &str) -> Option<Config> {
        let name = name.trim().trim_matches('\'').trim_matches('"');
        let name = match name.split_once('.') {
            Some((schema, rest)) if schema.trim_matches('"').eq_ignore_ascii_case("pg_catalog") => rest.trim_matches('"'),
            _ => name,
        };
        if name.eq_ignore_ascii_case("english") {
            return Some(Config::ENGLISH);
        }
        if name.eq_ignore_ascii_case("simple") {
            return Some(Config::SIMPLE);
        }
        LANGUAGES.iter().position(|l| name.eq_ignore_ascii_case(l.0)).map(|i| Config(FIRST + i as u8))
    }

    /// [`Self::named`], or PostgreSQL's refusal.
    pub fn read(name: &str) -> Result<Config, String> {
        Config::named(name).ok_or_else(|| format!("text search configuration \"{}\" does not exist", name.trim().trim_matches('\'')))
    }

    pub fn name(self) -> &'static str {
        match self {
            Config::ENGLISH => "english",
            Config::SIMPLE => "simple",
            Config(n) => LANGUAGES[(n - FIRST) as usize].0,
        }
    }

    /// The number, for a shape's hash: 0 and 1 are what the flag "is it
    /// `simple`" hashed as before there were languages.
    pub fn number(self) -> u8 {
        self.0
    }

    /// The code of an index method over this configuration's lexemes, on disk.
    pub fn method_code(self) -> u8 {
        match self {
            Config::ENGLISH => 5,
            Config::SIMPLE => 6,
            Config(n) => 32 + n,
        }
    }

    /// The configuration [`Self::method_code`] gave `code` to.
    pub fn of_method_code(code: u8) -> Option<Config> {
        match code {
            5 => Some(Config::ENGLISH),
            6 => Some(Config::SIMPLE),
            _ => code.checked_sub(32).filter(|n| (FIRST..FIRST + LANGUAGES.len() as u8).contains(n)).map(Config),
        }
    }

    /// The version of the rules that make its lexemes.
    pub fn derive_version(self) -> u32 {
        if self.is_language() { LANGUAGE_DERIVE_VERSION } else { super::INDEX_DERIVE_VERSION }
    }

    /// One of [`LANGUAGES`], which are split and lowercased as PostgreSQL
    /// does it and not as `english` is here.
    pub(super) fn is_language(self) -> bool {
        self.0 >= FIRST
    }

    /// Whether `c` belongs to the word before it (`in_word`) or begins one.
    ///
    /// `english` and `simple` keep an apostrophe inside a word; PostgreSQL's
    /// parser ends the word there (`l'avion` is `l` and `avion`), and keeps a
    /// combining mark in it, without which a Hindi or Tamil word falls apart.
    pub(super) fn word_char(self, c: char, in_word: bool) -> bool {
        c.is_alphanumeric()
            || (in_word && if self.is_language() { unicode_normalization::char::is_combining_mark(c) } else { c == '\'' })
    }

    /// The lexeme a word of a document or query becomes; `None` for a stop
    /// word, which still counts a position.
    pub(super) fn lexeme(self, word: &str) -> Option<String> {
        match self {
            Config::SIMPLE => Some(word.to_lowercase()).filter(|w| !w.is_empty()),
            Config::ENGLISH => {
                let lower = word.to_lowercase();
                if super::is_stop_word(&lower) {
                    return None;
                }
                Some(super::stem(&lower)).filter(|w| !w.is_empty())
            }
            Config(n) => {
                let at = (n - FIRST) as usize;
                let (name, algorithm, _) = LANGUAGES[at];
                // A word of digits and letters is a `numword`, which
                // PostgreSQL only lowercases.
                let lower = lower(word);
                if word.chars().any(|c| c.is_numeric()) || word.len() > MAX_STEMMED {
                    return Some(lower);
                }
                // These two read a word of plain ASCII as English.
                if matches!(name, "hindi" | "russian") && word.is_ascii() {
                    return Config::ENGLISH.lexeme(word);
                }
                if STOPS[at].contains(lower.as_str()) {
                    return None;
                }
                Some(Stemmer::new(algorithm).stem(&lower).into_owned()).filter(|w| !w.is_empty())
            }
        }
    }
}

/// Lowercase one character at a time, as PostgreSQL does: a Greek capital
/// sigma is `σ` wherever it stands (the stemmer reads `ς` as that too), and
/// the Turkish `İ` is `i`, not `i` and a dot.
fn lower(word: &str) -> String {
    word.chars()
        .map(|c| match c {
            'İ' => 'i',
            _ => {
                let mut l = c.to_lowercase();
                match (l.next(), l.next()) {
                    (Some(one), None) => one,
                    _ => c,
                }
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use super::*;

    fn vector(configuration: &str, document: &str) -> String {
        to_tsvector(configuration, document)
    }

    /// What a full-text index over a language keys rows by, frozen: see
    /// [`LANGUAGE_DERIVE_VERSION`]. One line for each language.
    #[test]
    fn language_lexemes_are_frozen() {
        let table = include_str!("language_lexemes.tsv");
        let mut seen = Vec::new();
        for line in table.lines().filter(|l| !l.is_empty() && !l.starts_with('#')) {
            let [name, document, want] = line.split('\t').collect::<Vec<_>>()[..] else { panic!("{line}") };
            assert_eq!(vector(name, document), want, "{name}: {document}");
            seen.push(name);
        }
        for (name, ..) in LANGUAGES {
            assert!(seen.contains(&name), "no line for {name}");
        }
        assert_eq!(LANGUAGE_DERIVE_VERSION, 1, "bumped: update the table to the new lexemes");
    }

    /// Prints the table of [`language_lexemes_are_frozen`], for a bump.
    #[test]
    #[ignore = "prints the table"]
    fn print_the_language_table() {
        for line in include_str!("language_lexemes.tsv").lines() {
            match line.split('\t').collect::<Vec<_>>()[..] {
                [name, document, ..] => println!("{name}\t{document}\t{}", vector(name, document)),
                _ => println!("{line}"),
            }
        }
    }

    #[test]
    fn a_language_finds_its_inflected_words() {
        for (name, document, query) in [
            ("german", "Die Häuser standen an den Straßen", "Haus & Straße"),
            ("french", "Les chevaux mangeaient l'herbe de l'avion", "cheval & avion & manger"),
            ("greek", "Οι άνθρωποι διάβαζαν τα βιβλία ΣΤΟΥΣ ΔΡΟΜΟΥΣ", "άνθρωπος & βιβλία & δρόμος"),
            ("spanish", "Las niñas corrían rápidamente", "niña & correr"),
            ("russian", "Мы читали интересные книги about databases", "книга & интересный & database"),
            ("italian", "Gli amici mangiavano nell'albergo", "amico & albergo"),
            ("swedish", "Flickorna sprang genom skogarna", "flicka & skog"),
            ("turkish", "İstanbul'daki evler kitaplar", "istanbul & ev & kitap"),
            ("hindi", "लड़कियों ने स्कूल में किताबें पढ़ीं", "लड़की & स्कूल & किताब"),
        ] {
            let v = vector(name, document);
            let q = to_tsquery(name, query).unwrap();
            assert!(matches(&v, &q), "{name}: {v} @@ {q}");
        }
    }

    #[test]
    fn a_combining_mark_stays_in_its_word() {
        assert_eq!(words(Config::named("hindi").unwrap(), "स्कूल में"), ["स्कूल", "में"]);
        // As `english` and `simple` split it, and their indexes hold it.
        assert_eq!(words(Config::SIMPLE, "don't l'avion"), ["don't", "l'avion"]);
        assert_eq!(words(Config::named("french").unwrap(), "don't l'avion"), ["don", "t", "l", "avion"]);
    }

    #[test]
    fn stop_words_numbers_and_long_words() {
        assert_eq!(vector("german", "der Hund und die Katze"), "'hund':2 'katz':5");
        assert_eq!(vector("german", "B2B Häuser42"), "'b2b':1 'häuser42':2");
        let long = "a".repeat(1001);
        assert_eq!(vector("german", &long), format!("'{long}':1"));
        assert_eq!(vector("russian", "The running КНИГИ"), "'run':2 'книг':3");
        assert_eq!(plainto_tsquery("german", "der und die"), "");
        assert_eq!(to_tsquery("french", "l'avion:*").unwrap(), "'avion':*");
        assert_eq!(phraseto_tsquery("german", "Hund und Katze"), "'hund' <2> 'katz'");
    }

    #[test]
    fn names_numbers_and_codes_round_trip() {
        let all = Config::all();
        assert_eq!(all.len(), 29);
        assert!(all.contains(&(13241, "english")) && all.contains(&(3748, "simple")));
        let mut codes = Vec::new();
        for (_, name) in all {
            let c = Config::named(name).unwrap();
            assert_eq!(c.name(), name);
            assert_eq!(Config::of_method_code(c.method_code()), Some(c));
            codes.push(c.method_code());
        }
        codes.sort_unstable();
        codes.dedup();
        assert_eq!(codes.len(), 29);
        // Every other method's code is none of these.
        for code in (0..5).chain(7..34).chain([61, 255]) {
            assert_eq!(Config::of_method_code(code), None, "{code}");
        }
        assert_eq!(Config::named("pg_catalog.German"), Config::named("german"));
        assert_eq!(Config::named("klingon"), None);
        assert_eq!(Config::read("klingon").unwrap_err(), "text search configuration \"klingon\" does not exist");
    }

    /// Every word of Snowball's own lists: `SNOWBALL_DATA` names a checkout
    /// of github.com/snowballstem/snowball-data. Prints how many agree.
    #[test]
    #[ignore = "reads SNOWBALL_DATA"]
    fn the_stemmers_agree_with_snowballs_lists() {
        let root = std::path::PathBuf::from(std::env::var("SNOWBALL_DATA").expect("SNOWBALL_DATA"));
        for (name, algorithm, _) in LANGUAGES {
            let dir = root.join(if name == "dutch" && root.join("dutch_porter").is_dir() { "dutch_porter" } else { name });
            let read = |f: &str| {
                let plain = dir.join(f);
                if plain.is_file() {
                    return std::fs::read_to_string(plain).unwrap();
                }
                let out = std::process::Command::new("gzip").arg("-dc").arg(dir.join(format!("{f}.gz"))).output().unwrap();
                String::from_utf8(out.stdout).unwrap()
            };
            let (words, stems) = (read("voc.txt"), read("output.txt"));
            let (mut all, mut same) = (0, 0);
            for (w, want) in words.lines().zip(stems.lines()) {
                all += 1;
                let got = Stemmer::new(algorithm).stem(w).into_owned();
                if got == want {
                    same += 1;
                } else if all - same <= 2 {
                    println!("  {name}: {w} -> {got}, the list says {want}");
                }
            }
            println!("{name}: {same} of {all}");
            assert!(all > 0, "{name}: no words");
        }
    }
}
