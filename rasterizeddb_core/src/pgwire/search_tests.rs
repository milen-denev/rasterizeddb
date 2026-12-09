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
        "A [Knight]'s Tale"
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
/// columns as `text`, then their indexes by name) declare them again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_catalogue_lists_search_columns_and_a_dump_restores_them() {
    let db = db().await;
    let mut s = session(&db);
    films(&db, &mut s).await;
    let listed = ok(&db, &mut s, "SELECT column_name, configuration, embedding, declaration FROM pg_rdb_search_columns WHERE table_name = 'films' ORDER BY column_name").await;
    let row = |r: &Vec<Option<String>>| r.iter().map(|c| c.clone().unwrap_or_default()).collect::<Vec<_>>().join("|");
    assert_eq!(listed.iter().map(row).collect::<Vec<_>>(), ["body|english|none|search_text", "title|english|none|search_text"]);
    // What a dump writes for a table like it.
    ok(&db, &mut s, "CREATE TABLE copy (id bigint PRIMARY KEY, title text, code text)").await;
    ok(&db, &mut s, "INSERT INTO copy VALUES (1, 'The Dark Knight', 'AB-1'), (2, 'Dark City', 'CD-2')").await;
    ok(&db, &mut s, "CREATE INDEX __rdb_search_copy_title ON copy USING gin (to_tsvector('english', title))").await;
    ok(&db, &mut s, "CREATE INDEX __rdb_search_copy_code ON copy USING gin (to_tsvector('simple', code))").await;
    let listed = ok(&db, &mut s, "SELECT column_name, configuration, embedding, declaration FROM pg_rdb_search_columns WHERE table_name = 'copy' ORDER BY column_name").await;
    assert_eq!(listed.iter().map(row).collect::<Vec<_>>(), ["code|simple|none|search_text('simple')", "title|english|none|search_text"]);
    assert_eq!(ids(&db, &mut s, "SELECT id FROM copy WHERE search(title, 'knigth')").await, ["1"]);
    assert_eq!(ids(&db, &mut s, "SELECT id FROM copy WHERE search(code, 'cd')").await, ["2"]);
    // Written twice, it is there already.
    ok(&db, &mut s, "CREATE INDEX __rdb_search_copy_title ON copy USING gin (to_tsvector('english', title))").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pg_rdb_search_columns WHERE table_name = 'copy'").await, "2");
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
        ("SELECT search_highlight(year) FROM films WHERE search(title, 'x')", "not a column of"),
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
        assert!(std::time::Instant::now() < deadline, "{done} of {rows} texts embedded");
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
