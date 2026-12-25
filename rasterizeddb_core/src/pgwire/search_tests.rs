//! `search_text` columns, driven as a client drives them: the type in DDL,
//! `search(...)` with typos, prefixes, phrases and exclusions, the score,
//! highlights and snippets, and, where the model's files are at hand, the
//! semantic side.
//!
//! The semantic tests read the model from `RDB_SEMANTIC_MODEL_DIR` and pass
//! with a note when it is not set: the files are 220 MB and ship in the
//! release packages, not in the repository.

use super::feature_round_tests::{Rows, column, db, ok, q};
use super::owner_tests::{Session, session};
use super::*;

async fn one(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let rows = ok(db, s, sql).await;
    assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
    rows[0][0].clone().unwrap_or_else(|| "NULL".into())
}

async fn ids(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    column(&ok(db, s, sql).await)
}

async fn films(db: &Arc<Database>, s: &mut Session) {
    ok(db, s, "CREATE TABLE films (id bigint PRIMARY KEY, title search_text, body search_text, year int)").await;
    for (id, title, body, year) in [
        (1, "The Dark Knight", "Batman faces the Joker, a criminal mastermind who plunges Gotham into chaos.", 2008),
        (2, "Dark City", "A man wakes with no memory in a city where the sun never rises.", 1998),
        (3, "A Knight's Tale", "A peasant squire passes himself off as a knight and wins jousting tournaments.", 2001),
        (4, "Batman Begins", "Bruce Wayne trains with the League of Shadows and returns as the dark knight of Gotham.", 2005),
        (5, "The Shining", "A writer takes a winter job at an isolated hotel and loses his mind.", 1980),
        (6, "Running on Empty", "A family on the run from the FBI; the eldest son wants to study music.", 1988),
    ] {
        ok(db, s, &format!("INSERT INTO films (id, title, body, year) VALUES ({id}, '{}', '{}', {year})", title.replace('\'', "''"), body.replace('\'', "''"))).await;
    }
}

/// The statement the feature is for: a typed word with a typo finds the
/// rows, best first, with another condition beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_box_finds_rows_through_a_typo() {
    let db = db().await;
    let mut s = session(&db);
    films(&db, &mut s).await;
    let found = ids(&db, &mut s, "SELECT id FROM films WHERE search(title, body, 'dark knigth') ORDER BY search_score() DESC, id").await;
    assert_eq!(found, ["1", "4"], "both words, in the title first");
    // The same without the typo, and with another condition.
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, body, 'dark knight') ORDER BY search_score() DESC, id").await, ["1", "4"]);
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, body, 'dark knigth') AND year < 2006").await, ["4"]);
    // A limit, the score in the select list, a count.
    let top = ok(&db, &mut s, "SELECT id, search_score() FROM films WHERE search(title, body, 'dark knight') ORDER BY search_score() DESC LIMIT 1").await;
    assert_eq!(top.len(), 1);
    assert_eq!(top[0][0].as_deref(), Some("1"));
    let score: f64 = top[0][1].as_deref().unwrap().parse().unwrap();
    assert!(score > 0.0 && score <= 1.0, "{score}");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM films WHERE search(title, 'dark')").await, "2");
    // Nothing typed, and a word no text has.
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM films WHERE search(title, body, '')").await, "0");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM films WHERE search(title, body, 'zeppelin')").await, "0");
}

/// An argument left out is an error of the statement, not of the server.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_search_with_an_argument_left_out_is_an_error() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE t (id int PRIMARY KEY, body search_text)").await;
    for sql in ["SELECT id FROM t WHERE search(, 'x')", "SELECT id FROM t WHERE search(body,, 'x')", "SELECT id FROM t WHERE search(,)"] {
        q(&db, &mut s, sql).await.expect_err(sql);
    }
    ok(&db, &mut s, "SELECT id FROM t WHERE search(body, 'x')").await;
}

/// A prepared search is described as it runs: a driver that asks for the
/// portal's description gets the score's, the highlight's and the snippet's
/// columns, with or without a placeholder for the text.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prepared_search_is_described() {
    let db = db().await;
    let mut s = session(&db);
    films(&db, &mut s).await;
    for sql in [
        "SELECT id, search_score() FROM films WHERE search(title, body, 'dark') ORDER BY search_score() DESC LIMIT 3",
        "SELECT id, search_score() AS s FROM films WHERE search(title, body, $1) ORDER BY search_score() DESC LIMIT 3",
        "SELECT id, search_highlight(title) AS h FROM films WHERE search(title, 'dark')",
        "SELECT id, search_snippet(body) FROM films WHERE search(body, $1)",
    ] {
        let described = describe_for_wire(&db, sql).await.unwrap();
        let (columns, _) = described.unwrap_or_else(|| panic!("{sql}: not described"));
        assert_eq!(columns.len(), 2, "{sql}: {columns:?}");
        assert_eq!(columns[0].1, DbType::I64, "{sql}");
        let wanted = if sql.contains("search_score") { DbType::F64 } else { DbType::STRING };
        assert_eq!(columns[1].1, wanted, "{sql}: {columns:?}");
    }
}

/// A word is completed, stemmed, required, excluded and read as a phrase.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn words_are_completed_stemmed_excluded_and_phrased() {
    let db = db().await;
    let mut s = session(&db);
    films(&db, &mut s).await;
    // The last word is completed as it is typed.
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, 'kni') ORDER BY id").await, ["1", "3"]);
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, 'kni', prefix => false) ORDER BY id").await, Vec::<String>::new());
    // English: `run` finds `Running`, `cities` finds `city`.
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, body, 'cities') ORDER BY id").await, ["2"]);
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, 'run') ORDER BY id").await, ["6"]);
    // Every word by default; any of them when asked.
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, 'dark city') ORDER BY id").await, ["2"]);
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, 'dark city', match => 'any') ORDER BY id").await, ["1", "2"]);
    // Excluded, and a phrase.
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, 'dark -knight') ORDER BY id").await, ["2"]);
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, body, '\"dark knight\"') ORDER BY id").await, ["1", "4"]);
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, body, '\"knight dark\"') ORDER BY id").await, Vec::<String>::new());
    // Typos off: the word as typed, which no text has.
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM films WHERE search(title, 'knigth', typos => false, prefix => false)").await, "0");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM films WHERE search(title, 'knigth', prefix => false)").await, "2");
}

/// Punctuation that is part of a word is looked for, whichever way the rows
/// are read: by the index, by its ranks, counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_word_is_found_with_its_punctuation() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE tools (id int PRIMARY KEY, name search_text)").await;
    ok(&db, &mut s, "INSERT INTO tools VALUES (1, 'Notepad++ 8'), (2, 'Notepad'), (3, 'Learn C++'), (4, 'Learn C#'), (5, 'Vitamin C'), (6, 'ASP.NET')").await;
    for (query, expected) in [
        ("notepad++", vec!["1"]),
        ("notepad", vec!["1", "2"]),
        ("c++", vec!["3"]),
        ("c#", vec!["4"]),
        ("learn -c++", vec!["4"]),
        (".net", vec!["6"]),
    ] {
        assert_eq!(ids(&db, &mut s, &format!("SELECT id FROM tools WHERE search(name, '{query}') ORDER BY id")).await, expected, "{query}");
        assert_eq!(
            one(&db, &mut s, &format!("SELECT count(*) FROM tools WHERE search(name, '{query}')")).await,
            expected.len().to_string(),
            "{query}"
        );
        let mut best = ids(&db, &mut s, &format!("SELECT id FROM tools WHERE search(name, '{query}') ORDER BY search_score() DESC LIMIT 10")).await;
        best.sort();
        assert_eq!(best, expected, "{query}: ranked");
    }
}

/// The found words are marked, and a long text is cut around them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn highlights_and_snippets_mark_what_was_found() {
    let db = db().await;
    let mut s = session(&db);
    films(&db, &mut s).await;
    assert_eq!(
        one(&db, &mut s, "SELECT search_highlight(title) FROM films WHERE search(title, body, 'dark knigth') AND id = 1").await,
        "The <mark>Dark</mark> <mark>Knight</mark>"
    );
    assert_eq!(
        one(&db, &mut s, "SELECT search_highlight(title, '[', ']') FROM films WHERE search(title, 'knights') AND id = 3").await,
        "A [Knight's] Tale"
    );
    let snippet = one(&db, &mut s, "SELECT search_snippet(body, 6) FROM films WHERE search(title, body, 'gotham') AND id = 4").await;
    assert!(snippet.contains("<mark>Gotham</mark>"), "{snippet}");
    assert!(snippet.starts_with('…'), "{snippet}");
    assert!(snippet.split_whitespace().count() <= 7, "{snippet}");
    let short = one(&db, &mut s, "SELECT search_snippet(title, 10, '*', '*') FROM films WHERE search(title, 'shining')").await;
    assert_eq!(short, "The *Shining*");
}

/// The companions are hidden, the column is `text`, and writes keep what a
/// search reads in step with the text.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_column_is_text_and_follows_its_writes() {
    let db = db().await;
    let mut s = session(&db);
    films(&db, &mut s).await;
    let all = ok(&db, &mut s, "SELECT * FROM films WHERE id = 1").await;
    assert_eq!(all[0].len(), 4, "the companions are not columns: {all:?}");
    assert_eq!(
        one(&db, &mut s, "SELECT data_type FROM information_schema.columns WHERE table_name = 'films' AND column_name = 'title'").await,
        "text"
    );
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM information_schema.columns WHERE table_name = 'films'").await, "4");
    // An update is found by its new text and not by its old.
    ok(&db, &mut s, "UPDATE films SET title = 'Insomnia' WHERE id = 2").await;
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, 'insomnia')").await, ["2"]);
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, 'city')").await, Vec::<String>::new());
    // A delete, a NULL, a rollback.
    ok(&db, &mut s, "DELETE FROM films WHERE id = 5").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM films WHERE search(title, 'shining')").await, "0");
    ok(&db, &mut s, "INSERT INTO films (id, title, body, year) VALUES (7, NULL, 'Only a body about lighthouses', 2019)").await;
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, body, 'lighthouse')").await, ["7"]);
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "UPDATE films SET title = 'Zeppelin' WHERE id = 1").await;
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM films WHERE search(title, 'zeppelin')").await, "0");
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, 'dark knight')").await, ["1"]);
    // A companion cannot be written.
    q(&db, &mut s, "UPDATE films SET __st_title = NULL WHERE id = 1").await.expect_err("a generated column");
    // UPDATE and DELETE by a search.
    ok(&db, &mut s, "UPDATE films SET year = 1 WHERE search(title, 'batman')").await;
    assert_eq!(one(&db, &mut s, "SELECT id FROM films WHERE year = 1").await, "4");
    ok(&db, &mut s, "DELETE FROM films WHERE search(title, 'batman')").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM films WHERE id = 4").await, "0");
}

/// `ALTER TABLE` makes, changes and unmakes a search column, over the rows
/// already there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn alter_table_declares_and_undeclares_search() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE notes (id int PRIMARY KEY, body text)").await;
    ok(&db, &mut s, "INSERT INTO notes VALUES (1, 'Quarterly revenue forecast'), (2, 'Lunch menu for Friday')").await;
    let refused = q(&db, &mut s, "SELECT id FROM notes WHERE search(body, 'revenue')").await.expect_err("not a search column yet");
    assert!(refused.contains("search"), "{refused}");
    ok(&db, &mut s, "ALTER TABLE notes ALTER COLUMN body SET SEARCH").await;
    assert_eq!(ids(&db, &mut s, "SELECT id FROM notes WHERE search(body, 'revenu')").await, ["1"]);
    ok(&db, &mut s, "INSERT INTO notes VALUES (3, 'Revenue by region')").await;
    assert_eq!(ids(&db, &mut s, "SELECT id FROM notes WHERE search(body, 'revenue') ORDER BY id").await, ["1", "3"]);
    // Another configuration: `simple` does not stem.
    ok(&db, &mut s, "ALTER TABLE notes ALTER COLUMN body SET SEARCH ('simple')").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM notes WHERE search(body, 'forecasts', typos => false, prefix => false)").await, "0");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM notes WHERE search(body, 'forecast', typos => false)").await, "1");
    // A new column, with the type.
    ok(&db, &mut s, "ALTER TABLE notes ADD COLUMN title search_text").await;
    ok(&db, &mut s, "UPDATE notes SET title = 'Friday' WHERE id = 2").await;
    assert_eq!(ids(&db, &mut s, "SELECT id FROM notes WHERE search(title, 'friday')").await, ["2"]);
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM information_schema.columns WHERE table_name = 'notes'").await, "3");
    // Renaming is refused; dropping the search leaves text; dropping the
    // column takes what was made for it.
    q(&db, &mut s, "ALTER TABLE notes RENAME COLUMN title TO heading").await.expect_err("named for its column");
    ok(&db, &mut s, "ALTER TABLE notes ALTER COLUMN body DROP SEARCH").await;
    q(&db, &mut s, "SELECT id FROM notes WHERE search(body, 'revenue')").await.expect_err("text again");
    assert_eq!(one(&db, &mut s, "SELECT body FROM notes WHERE id = 2").await, "Lunch menu for Friday");
    ok(&db, &mut s, "ALTER TABLE notes DROP COLUMN title").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM information_schema.columns WHERE table_name = 'notes'").await, "2");
    ok(&db, &mut s, "ALTER TABLE notes ADD COLUMN title search_text('simple')").await;
    ok(&db, &mut s, "DROP TABLE notes").await;
}

/// The catalogue lists the search columns, and a dump's statements (the
/// columns as `text`, then the table's indexes as the catalogue defines
/// them) declare them again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_catalogue_lists_search_columns_and_a_dump_restores_them() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE src (id bigint PRIMARY KEY, title search_text, code search_text('simple'), body search_text('english', semantic))").await;
    ok(&db, &mut s, "INSERT INTO src VALUES (1, 'The Dark Knight', 'AB-1', 'A vigilante'), (2, 'Dark City', 'CD-2', 'No sun')").await;
    let row = |r: &Vec<Option<String>>| r.iter().map(|c| c.clone().unwrap_or_default()).collect::<Vec<_>>().join("|");
    let listed = |table: &'static str| format!("SELECT column_name, configuration, embedding, declaration FROM pg_rdb_search_columns WHERE table_name = '{table}' ORDER BY column_name");
    let expected = ["body|english|background|search_text('english', semantic)", "code|simple|none|search_text('simple')", "title|english|none|search_text"];
    assert_eq!(ok(&db, &mut s, &listed("src")).await.iter().map(row).collect::<Vec<_>>(), expected);
    // The indexes as a dump reads them, in name order, written for a copy
    // of the table whose columns are text.
    let definitions = column(&ok(&db, &mut s, "SELECT indexdef FROM pg_indexes WHERE tablename = 'src' AND indexname LIKE 'rdb_search%' ORDER BY indexname").await);
    assert_eq!(definitions.len(), 4, "{definitions:?}");
    ok(&db, &mut s, "CREATE TABLE dst (id bigint PRIMARY KEY, title text, code text, body text)").await;
    ok(&db, &mut s, "INSERT INTO dst VALUES (1, 'The Dark Knight', 'AB-1', 'A vigilante'), (2, 'Dark City', 'CD-2', 'No sun')").await;
    for definition in &definitions {
        ok(&db, &mut s, &definition.replace("src", "dst")).await;
    }
    assert_eq!(ok(&db, &mut s, &listed("dst")).await.iter().map(row).collect::<Vec<_>>(), expected);
    assert_eq!(ids(&db, &mut s, "SELECT id FROM dst WHERE search(title, 'knigth', mode => 'keyword')").await, ["1"]);
    assert_eq!(ids(&db, &mut s, "SELECT id FROM dst WHERE search(code, 'cd')").await, ["2"]);
    assert_eq!(ids(&db, &mut s, "SELECT id FROM dst WHERE search(body, 'vigilante', mode => 'keyword')").await, ["1"]);
    // Written twice, it is there already.
    ok(&db, &mut s, &definitions[0].replace("src", "dst")).await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pg_rdb_search_columns WHERE table_name = 'dst'").await, "3");
}

/// A shop's catalogue as it is really written: Bulgarian words beside Latin
/// brand names and model codes (`A55`, `U25 5G`, `10C`), quotes and dashes
/// in the titles.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cyrillic_catalogue_with_model_codes_is_searched() {
    let db = db().await;
    let mut s = session(&db);
    for (table, declared) in [("shop", "search_text('simple')"), ("shop_en", "search_text")] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} (id int PRIMARY KEY, title {declared})")).await;
        for (id, title) in [
            (1, "Тефтер \"Wallet\" за UG Phone U25 5G"),
            (2, "Samsung Galaxy A04s - Тефтер Стойка"),
            (3, "Xiaomi Redmi 10C - Противоударен Гръб - Карбон Ауто"),
            (4, "Гръб със Защита за Камерата за Samsung Galaxy A55"),
            (5, "Стъклен Privacy Протектор за Samsung Galaxy A55"),
            (6, "Противоударен Гръб \"Трак\" за Xiaomi Redmi Note 12 Pro 4G"),
            (7, "Хидрогел Протектор Privacy"),
            (8, "Силиконов Гръб с Картинка за Samsung Galaxy A55"),
        ] {
            ok(&db, &mut s, &format!("INSERT INTO {table} VALUES ({id}, '{title}')")).await;
        }
    }
    for table in ["shop", "shop_en"] {
        for (typed, found) in [
            // A word, in any case.
            ("тефтер", vec!["1", "2"]),
            ("ТЕФТЕР", vec!["1", "2"]),
            // Two alphabets in one search; a model code.
            ("протектор a55", vec!["5"]),
            ("samsung a55 гръб", vec!["4", "8"]),
            ("a55", vec!["4", "5", "8"]),
            ("A04s", vec!["2"]),
            ("10c", vec!["3"]),
            ("5g", vec!["1"]),
            ("u25", vec!["1"]),
            // A letter left out, in each alphabet; the plural.
            ("samsng galaxy", vec!["2", "4", "5", "8"]),
            ("протектр", vec!["5", "7"]),
            ("протектори", vec!["5", "7"]),
            // A word being typed, an exclusion, a phrase.
            ("противоуд", vec!["3", "6"]),
            ("гръб -xiaomi", vec!["4", "8"]),
            ("\"redmi note\"", vec!["6"]),
            ("\"note redmi\"", vec![]),
            // The quoted name in a title is a word like any other.
            ("wallet", vec!["1"]),
            ("трак", vec!["6"]),
        ] {
            let got = ids(&db, &mut s, &format!("SELECT id FROM {table} WHERE search(title, '{typed}') ORDER BY id")).await;
            assert_eq!(got, found, "{table}: {typed}");
        }
        assert_eq!(
            one(&db, &mut s, &format!("SELECT search_highlight(title) FROM {table} WHERE search(title, 'протектр a55')")).await,
            "Стъклен Privacy <mark>Протектор</mark> за Samsung Galaxy <mark>A55</mark>",
            "{table}"
        );
    }
}

/// Text a search box is really given: quotes left open, only punctuation,
/// only an exclusion, a quote character, very long input, and text that
/// would be SQL if it were not a value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn odd_search_text_is_answered_not_failed() {
    let db = db().await;
    let mut s = session(&db);
    films(&db, &mut s).await;
    for typed in ["\"dark", "\"\"", "-", "--", "- -", "-\"", "!!! ???", "   ", "\t\n", "'' OR 1=1 --", "dark''; DROP TABLE films; --", "\\", "%", "_", "a", "the", "the a of", "-dark", "\"\" dark", "dark \"", "💥", "dark\u{0}knight"] {
        let sql = format!("SELECT count(*) FROM films WHERE search(title, body, '{}')", typed.replace('\'', "''").replace('\u{0}', " "));
        let count = one(&db, &mut s, &sql).await;
        assert!(count.parse::<u32>().is_ok(), "{typed:?}: {count}");
    }
    // An open quote reads as the words; only an exclusion finds nothing.
    assert_eq!(ids(&db, &mut s, "SELECT id FROM films WHERE search(title, '\"dark knight') ORDER BY id").await, ["1"]);
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM films WHERE search(title, '-dark')").await, "0");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM films").await, "6", "the table is still there");
    // Very long input, and many words.
    let long = "dark ".repeat(2000);
    assert_eq!(ids(&db, &mut s, &format!("SELECT id FROM films WHERE search(title, '{long}') ORDER BY id")).await, ["1", "2"]);
    let word = "x".repeat(5000);
    assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM films WHERE search(title, '{word}')")).await, "0");
    // A NULL text, a bound-looking expression, an empty table.
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM films WHERE search(title, NULL)").await, "0");
    ok(&db, &mut s, "CREATE TABLE none (id int PRIMARY KEY, t search_text)").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM none WHERE search(t, 'dark')").await, "0");
    // Text the column is given: empty, blank, very long, quotes.
    ok(&db, &mut s, "INSERT INTO none VALUES (1, ''), (2, '   '), (3, NULL), (4, 'it''s \"quoted\" <b>bold</b> & more')").await;
    ok(&db, &mut s, &format!("INSERT INTO none VALUES (5, '{}')", "lorem ipsum dolor ".repeat(20000))).await;
    assert_eq!(ids(&db, &mut s, "SELECT id FROM none WHERE search(t, 'quoted bold')").await, ["4"]);
    assert_eq!(ids(&db, &mut s, "SELECT id FROM none WHERE search(t, 'ipsum')").await, ["5"]);
    // What is marked is the text's own, with nothing of the marks' escaped
    // or lost.
    assert_eq!(
        one(&db, &mut s, "SELECT search_highlight(t) FROM none WHERE search(t, 'bold')").await,
        "it's \"quoted\" <b><mark>bold</mark></b> & more"
    );
    let cut = one(&db, &mut s, "SELECT search_snippet(t, 5) FROM none WHERE search(t, 'dolor')").await;
    assert!(cut.len() < 200 && cut.contains("<mark>dolor</mark>"), "{cut}");
}

/// What the statement cannot mean is said, not guessed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_cannot_be_read_is_refused() {
    let db = db().await;
    let mut s = session(&db);
    films(&db, &mut s).await;
    for (sql, says) in [
        ("SELECT id FROM films WHERE search(year, 'x')", "not a search_text column"),
        ("SELECT id FROM films WHERE search(title)", "then the text"),
        ("SELECT id FROM films WHERE search(title, 'x', mode => 'semantic')", "semantic"),
        ("SELECT id FROM films WHERE search(title, 'x', mode => 'fuzzy')", "mode is"),
        ("SELECT id FROM films WHERE search(title, 'x', colour => 'red')", "unknown option"),
        ("SELECT search_score() FROM films", "no search"),
        ("SELECT search_highlight(year) FROM films WHERE search(title, 'dark')", "not a column of"),
        ("CREATE TABLE bad (id int PRIMARY KEY, t search_text('klingon'))", "english"),
        ("CREATE TABLE bad (id int PRIMARY KEY, n int, t search_text(embed => 'immediate'))", "semantic"),
    ] {
        let error = q(&db, &mut s, sql).await.expect_err(sql);
        assert!(error.contains(says), "{sql}: {error}");
    }
    // A table of this name was never made by a refused statement.
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'bad'").await, "0");
}

/// Many rows: the index proposes the rows and the answers are the scan's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_indexed_search_answers_as_the_rows_do() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE docs (id int PRIMARY KEY, body search_text('simple'))").await;
    let words = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel", "india", "juliet"];
    let mut expected_alpha_echo = Vec::new();
    let mut values = Vec::new();
    for id in 0..2000u32 {
        let (a, b, c) = (words[(id % 10) as usize], words[(id / 10 % 10) as usize], words[(id / 100 % 10) as usize]);
        if [a, b, c].contains(&"alpha") && [a, b, c].contains(&"echo") {
            expected_alpha_echo.push(id.to_string());
        }
        values.push(format!("({id}, '{a} {b} {c} item{id}')"));
        if values.len() == 200 {
            ok(&db, &mut s, &format!("INSERT INTO docs VALUES {}", values.join(", "))).await;
            values.clear();
        }
    }
    let found = ids(&db, &mut s, "SELECT id FROM docs WHERE search(body, 'alpha echo', typos => false, prefix => false) ORDER BY id").await;
    assert_eq!(found, expected_alpha_echo);
    // A typo of a word every tenth row has, and one row's own word.
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM docs WHERE search(body, 'foxtrto', prefix => false)").await, "542");
    assert_eq!(ids(&db, &mut s, "SELECT id FROM docs WHERE search(body, 'item1234', typos => false)").await, ["1234"]);
    // The best page, with a filter beside the search.
    let page: Rows = ok(&db, &mut s, "SELECT id FROM docs WHERE search(body, 'juliet') AND id < 100 ORDER BY search_score() DESC, id LIMIT 5").await;
    assert_eq!(page.len(), 5);
}

// ------------------------------------------------------------- semantic

/// What the embedding task does to a row, without the model: reads the
/// texts that have no vector, stores one, and a text changed since is not
/// given the vector of the old one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_is_stored_beside_the_text_it_was_made_from() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE memo (id int PRIMARY KEY, body search_text('english', semantic))").await;
    ok(&db, &mut s, "INSERT INTO memo VALUES (1, 'first text'), (2, 'second text'), (3, ''), (4, NULL)").await;
    let pending = "SELECT id::text, body FROM memo WHERE __sv_body IS NULL AND body IS NOT NULL AND body <> '' ORDER BY memo.id LIMIT 64";
    assert_eq!(ids(&db, &mut s, pending).await, ["1", "2"]);
    let vector = format!("[{}]", vec!["0.05"; 384].join(","));
    let store = |id: u32, text: &str| format!("UPDATE memo SET __sv_body = __rdb_search_store('{vector}') WHERE id = '{id}' AND __sv_body IS NULL AND body = '{text}'");
    ok(&db, &mut s, &store(1, "first text")).await;
    assert_eq!(ids(&db, &mut s, pending).await, ["2"]);
    // The text moved on while it was being embedded: nothing is stored.
    ok(&db, &mut s, "UPDATE memo SET body = 'second text, edited' WHERE id = 2").await;
    ok(&db, &mut s, &store(2, "second text")).await;
    assert_eq!(ids(&db, &mut s, pending).await, ["2"]);
    // A text written again loses the vector of the old one; another column's
    // update keeps it.
    ok(&db, &mut s, "UPDATE memo SET body = 'first text, edited' WHERE id = 1").await;
    assert_eq!(ids(&db, &mut s, pending).await, ["1", "2"]);
    ok(&db, &mut s, &store(1, "first text, edited")).await;
    ok(&db, &mut s, "UPDATE memo SET id = 10 WHERE id = 1").await;
    assert_eq!(ids(&db, &mut s, pending).await, ["2"]);
    // The same text assigned again keeps its vector, by an UPDATE and by an
    // upsert of every column.
    ok(&db, &mut s, "UPDATE memo SET body = 'first text, edited' WHERE id = 10").await;
    assert_eq!(ids(&db, &mut s, pending).await, ["2"]);
    ok(&db, &mut s, "INSERT INTO memo VALUES (10, 'first text, edited') ON CONFLICT (id) DO UPDATE SET body = excluded.body").await;
    assert_eq!(ids(&db, &mut s, pending).await, ["2"]);
    ok(&db, &mut s, "INSERT INTO memo VALUES (10, 'another text') ON CONFLICT (id) DO UPDATE SET body = excluded.body").await;
    assert_eq!(ids(&db, &mut s, pending).await, ["2", "10"]);
    ok(&db, &mut s, "UPDATE memo SET body = 'first text, edited' WHERE id = 10").await;
    // A vector of another width, or any other value, is refused.
    q(&db, &mut s, "UPDATE memo SET __sv_body = __rdb_search_store('[1,2,3]') WHERE id = 2").await.expect_err("three numbers");
    q(&db, &mut s, "UPDATE memo SET __sv_body = '[1,2,3]' WHERE id = 2").await.expect_err("a generated column");
    // Without a model the column answers by its words, in every mode but
    // the one that is only meaning.
    assert_eq!(ids(&db, &mut s, "SELECT id FROM memo WHERE search(body, 'edited', mode => 'keyword') ORDER BY id").await, ["2", "10"]);
}

/// The model's directory, when this run has one.
#[cfg(feature = "semantic")]
fn model() -> bool {
    match std::env::var_os("RDB_SEMANTIC_MODEL_DIR") {
        Some(dir) if std::path::Path::new(&dir).join("model.safetensors").is_file() => true,
        _ => {
            eprintln!("RDB_SEMANTIC_MODEL_DIR names no model: the semantic test is skipped");
            false
        }
    }
}

#[cfg(feature = "semantic")]
async fn until_embedded(db: &Arc<Database>, s: &mut Session, table: &str, column: &str, rows: usize) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(300);
    loop {
        let done = one(db, s, &format!("SELECT count(*) FROM {table} WHERE {column} IS NOT NULL")).await;
        if done == rows.to_string() {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{done} of {rows} texts embedded; the task says {:?}, {} waiting",
            crate::core::semantic::pending::last_error(),
            crate::core::semantic::pending::waiting()
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// A semantic column is found by what a text means, in words it does not
/// have, once the embedding task has read it; a column embedded by the
/// statement is found at once.
#[cfg(feature = "semantic")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_semantic_column_is_found_by_meaning() {
    if !model() {
        return;
    }
    // A catalogue starts the embedding task, as a server's does.
    let db = db().await;
    let catalogue = crate::core::database::catalog::DatabaseCatalog::single(db.clone());
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE articles (id int PRIMARY KEY, body search_text('english', semantic))").await;
    let texts = [
        "The cat sat on the windowsill watching the birds outside.",
        "Central banks raised interest rates again to slow inflation.",
        "The recipe needs two eggs, flour, butter and a pinch of salt.",
        "A new telescope captured images of a distant galaxy.",
        "The striker scored twice in the final minutes of the match.",
    ];
    for (id, text) in texts.iter().enumerate() {
        ok(&db, &mut s, &format!("INSERT INTO articles VALUES ({}, '{text}')", id + 1)).await;
    }
    // By its words at once.
    assert_eq!(ids(&db, &mut s, "SELECT id FROM articles WHERE search(body, 'telescope', mode => 'keyword')").await, ["4"]);
    until_embedded(&db, &mut s, "articles", "__sv_body", texts.len()).await;
    for (query, id) in [("a feline looking out of the window", "1"), ("monetary policy and prices", "2"), ("baking ingredients", "3"), ("astronomy", "4"), ("football goal", "5")] {
        let best = ids(&db, &mut s, &format!("SELECT id FROM articles WHERE search(body, '{query}', mode => 'semantic') ORDER BY search_score() DESC LIMIT 1")).await;
        assert_eq!(best, [id], "{query}");
        // Hybrid: the meaning carries a text that shares no word.
        let best = ids(&db, &mut s, &format!("SELECT id FROM articles WHERE search(body, '{query}') ORDER BY search_score() DESC LIMIT 1")).await;
        assert_eq!(best, [id], "hybrid: {query}");
    }
    // A new text is embedded again after its update.
    ok(&db, &mut s, "UPDATE articles SET body = 'Heavy rain flooded the valley overnight.' WHERE id = 5").await;
    until_embedded(&db, &mut s, "articles", "__sv_body", texts.len()).await;
    let best = ids(&db, &mut s, "SELECT id FROM articles WHERE search(body, 'a storm and rising water', mode => 'semantic') ORDER BY search_score() DESC LIMIT 1").await;
    assert_eq!(best, ["5"]);

    ok(&db, &mut s, "CREATE TABLE now (id int PRIMARY KEY, body search_text('english', semantic, embed => 'immediate'))").await;
    ok(&db, &mut s, "INSERT INTO now VALUES (1, 'The orchestra tuned their instruments before the concert.')").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM now WHERE __svi_body IS NOT NULL").await, "1");
    assert_eq!(ids(&db, &mut s, "SELECT id FROM now WHERE search(body, 'classical music performance', mode => 'semantic')").await, ["1"]);
    drop(catalogue);
}

/// `ORDER BY search_score() DESC LIMIT k` over a word most rows have: the
/// scan leaves out rows that cannot be in the page (`vector::NearestKeep`),
/// and the page is the one the whole sorted answer starts with.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_broad_search_keeps_only_its_best_rows() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE notes (id int PRIMARY KEY, grp int, body search_text('simple'))").await;
    let filler = ["lorem", "ipsum", "dolor", "amet", "tempor", "magna", "aliqua", "veniam", "nostrud", "ullamco", "laboris"];
    let mut state = 7u64;
    let mut next = |n: u64| {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (state >> 33) % n
    };
    for chunk in 0..6 {
        let mut values = Vec::new();
        for i in 0..500 {
            let id = chunk * 500 + i;
            let mut words: Vec<&str> = (0..3 + next(40)).map(|_| filler[next(filler.len() as u64) as usize]).collect();
            // Nine rows in ten have the word, some of them several times.
            if next(10) != 0 {
                for _ in 0..1 + next(4) {
                    words.insert(next(words.len() as u64) as usize, "harbour");
                }
            }
            values.push(format!("({id}, {}, '{}')", id % 7, words.join(" ")));
        }
        ok(&db, &mut s, &format!("INSERT INTO notes VALUES {}", values.join(","))).await;
    }
    let all = ok(&db, &mut s, "SELECT id, search_score() FROM notes WHERE search(body, 'harbour')").await;
    assert!(all.len() > 2500, "{} rows match", all.len());
    let ranked = |keep: &dyn Fn(i64) -> bool| -> Vec<String> {
        let mut rows: Vec<(f64, i64)> = all
            .iter()
            .map(|r| (r[1].as_deref().unwrap().parse().unwrap(), r[0].as_deref().unwrap().parse().unwrap()))
            .filter(|(_, id)| keep(*id))
            .collect();
        rows.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        rows.into_iter().map(|(_, id)| id.to_string()).collect()
    };
    let was_on = crate::core::vector::nearest_scan();
    let tops = crate::core::search::ranks::TOPS.load(std::sync::atomic::Ordering::Relaxed);
    let before = crate::core::vector::NEAREST_TURNED_AWAY.load(std::sync::atomic::Ordering::Relaxed);
    let everything = ranked(&|_| true);
    for (limit, offset) in [(1usize, 0usize), (20, 0), (20, 35), (400, 0)] {
        let page = ids(&db, &mut s, &format!("SELECT id FROM notes WHERE search(body, 'harbour') ORDER BY search_score() DESC, id LIMIT {limit} OFFSET {offset}")).await;
        assert_eq!(page, everything[offset..offset + limit], "LIMIT {limit} OFFSET {offset}");
    }
    let filtered = ranked(&|id| id % 7 == 3);
    let page = ids(&db, &mut s, "SELECT id FROM notes WHERE search(body, 'harbour') AND grp = 3 ORDER BY search_score() DESC, id LIMIT 15").await;
    assert_eq!(page, filtered[..15]);
    // The score beside the row is the one it was ordered by.
    let top = ok(&db, &mut s, "SELECT id, search_score() FROM notes WHERE search(body, 'harbour') ORDER BY search_score() DESC, id LIMIT 3").await;
    for (row, id) in top.iter().zip(&everything) {
        assert_eq!(row[0].as_deref(), Some(id.as_str()));
        let score = all.iter().find(|r| r[0].as_deref() == Some(id.as_str())).unwrap()[1].clone();
        assert_eq!(row[1], score);
    }
    // Rows were left out: by what the column's index ranks by, or, where
    // that keeps nothing, by the scan itself.
    let _ = was_on;
    let turned_away = crate::core::vector::NEAREST_TURNED_AWAY.load(std::sync::atomic::Ordering::Relaxed) - before;
    assert!(
        turned_away > 1000 || crate::core::search::ranks::TOPS.load(std::sync::atomic::Ordering::Relaxed) > tops,
        "neither the index nor the scan ({turned_away} rows) left rows out"
    );
}

/// A page of `ORDER BY search_score() DESC, id` is the start of the whole
/// answer in that order, whatever proposed its rows.
async fn page_is_exact(db: &Arc<Database>, s: &mut Session, table: &str, condition: &str, limit: usize, offset: usize) {
    let all = ok(db, s, &format!("SELECT id, search_score() FROM {table} WHERE {condition}")).await;
    let mut rows: Vec<(f64, i64)> =
        all.iter().map(|r| (r[1].as_deref().unwrap().parse().unwrap(), r[0].as_deref().unwrap().parse().unwrap())).collect();
    rows.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
    let wanted: Vec<String> = rows.iter().skip(offset).take(limit).map(|(_, id)| id.to_string()).collect();
    let page = ids(db, s, &format!("SELECT id FROM {table} WHERE {condition} ORDER BY search_score() DESC, id LIMIT {limit} OFFSET {offset}")).await;
    assert_eq!(page, wanted, "{condition} LIMIT {limit} OFFSET {offset} ({} rows match)", rows.len());
    // Without a second key any of the rows equal to the last may end the
    // page: the scores are the same ones.
    let scores = |ids: &[String]| -> Vec<f64> { ids.iter().map(|id| rows.iter().find(|(_, i)| i.to_string() == *id).unwrap().0).collect() };
    let loose = ids(db, s, &format!("SELECT id FROM {table} WHERE {condition} ORDER BY search_score() DESC LIMIT {limit} OFFSET {offset}")).await;
    assert_eq!(scores(&loose), scores(&wanted), "{condition} LIMIT {limit} OFFSET {offset}, no second key");
}

/// The best rows of a search are proposed by what the columns' indexes
/// rank by (`search::ranks`), and the page is the one the rows give:
/// several words, two columns, typos and prefixes, excluded words, another
/// condition, rows deleted and rewritten since.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_best_rows_come_from_the_index_and_are_the_same_rows() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE shop (id int PRIMARY KEY, grp int, title search_text('simple'), body search_text)").await;
    let nouns = ["harbour", "lantern", "compass", "anchor", "rudder", "galley", "mast", "keel", "sail", "rope", "tide", "gull"];
    let fill = ["quiet", "broken", "painted", "heavy", "narrow", "salted", "old", "bright", "worn", "spare"];
    let mut state = 11u64;
    let mut next = |n: u64| {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (state >> 33) % n
    };
    let rows = 4000;
    for chunk in 0..8 {
        let mut values = Vec::new();
        for i in 0..rows / 8 {
            let id = chunk * (rows / 8) + i;
            let title: Vec<&str> = (0..1 + next(4)).map(|_| if next(3) == 0 { nouns[next(4) as usize] } else { fill[next(fill.len() as u64) as usize] }).collect();
            let body: Vec<&str> = (0..4 + next(30))
                .map(|_| if next(4) == 0 { nouns[next(nouns.len() as u64) as usize] } else { fill[next(fill.len() as u64) as usize] })
                .collect();
            let body = if next(50) == 0 { "NULL".to_string() } else { format!("'{}'", body.join(" ")) };
            values.push(format!("({id}, {}, '{}', {body})", id % 9, title.join(" ")));
        }
        ok(&db, &mut s, &format!("INSERT INTO shop VALUES {}", values.join(","))).await;
    }
    let conditions = [
        "search(title, body, 'harbour')",
        "search(body, 'harbour lantern')",
        "search(title, body, 'harbour lantern compass')",
        "search(title, body, 'harbour lantern', match => 'any')",
        "search(title, body, 'harbor')",
        "search(title, body, 'lant')",
        "search(title, body, 'harbour -lantern')",
        "search(title, body, 'anchor rudder -gull -tide')",
        "search(title, body, 'harbour') AND grp = 4",
        "search(title, body, 'harbour') AND id < 600",
        "search(title, body, 'harbour') AND id % 61 = 5",
        "search(body, 'nosuchword')",
        // Not a conjunct of the clause: the rows answer.
        "(search(title, body, 'harbour') OR grp = 2)",
        "search(title, body, 'harbour') AND NOT (grp = 2)",
        "search(title, body, 'harbour') AND body IS NOT NULL",
        "search(title, body, 'the')",
    ];
    let check = async |db: &Arc<Database>, s: &mut Session| {
        for condition in conditions {
            for (limit, offset) in [(1usize, 0usize), (10, 0), (25, 40), (300, 0)] {
                page_is_exact(db, s, "shop", condition, limit, offset).await;
            }
        }
    };
    let tops = crate::core::search::ranks::TOPS.load(std::sync::atomic::Ordering::Relaxed);
    let widened = || {
        crate::core::rql::executor::SEARCH_TOP_RESCANS.load(std::sync::atomic::Ordering::Relaxed)
            + crate::core::rql::executor::SEARCH_TOP_WIDENED.load(std::sync::atomic::Ordering::Relaxed)
    };
    let rescans = widened();
    check(&db, &mut s).await;
    assert!(crate::core::search::ranks::TOPS.load(std::sync::atomic::Ordering::Relaxed) > tops + 20, "the indexes proposed no rows");
    // `id % 61 = 5` leaves one in sixty of the proposed rows: more are asked
    // for.
    assert!(widened() > rescans);
    // Rows deleted, rewritten without the word and with more of it.
    ok(&db, &mut s, "DELETE FROM shop WHERE id % 5 = 0").await;
    ok(&db, &mut s, "UPDATE shop SET body = 'quiet narrow rope' WHERE id % 7 = 1").await;
    ok(&db, &mut s, "UPDATE shop SET body = 'harbour harbour lantern harbour' WHERE id % 11 = 2").await;
    ok(&db, &mut s, "UPDATE shop SET title = 'harbour' WHERE id % 13 = 3").await;
    ok(&db, &mut s, "INSERT INTO shop VALUES (900001, 4, 'harbour lantern', 'harbour lantern compass'), (900002, 4, 'gull', NULL)").await;
    check(&db, &mut s).await;
    // Phrases are read in the rows.
    page_is_exact(&db, &mut s, "shop", "search(body, '\"harbour lantern\"')", 5, 0).await;
}

/// The rows proposed for a page are not the clause's answer: a count of it
/// after the page counts every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_is_not_kept_as_the_clause_s_answer() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE many (id int PRIMARY KEY, body search_text)").await;
    ok(&db, &mut s, "INSERT INTO many SELECT g, 'harbour ' || g FROM generate_series(1, 3000) AS g").await;
    for _ in 0..3 {
        let page = ids(&db, &mut s, "SELECT id FROM many WHERE search(body, 'harbour') ORDER BY search_score() DESC LIMIT 5").await;
        assert_eq!(page.len(), 5);
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM many WHERE search(body, 'harbour')").await, "3000");
        assert_eq!(ids(&db, &mut s, "SELECT id FROM many WHERE search(body, 'harbour')").await.len(), 3000);
    }
}
