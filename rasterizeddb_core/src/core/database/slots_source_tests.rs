//! The fence around the table maps (slice B3a; `docs/persistent-indexes.md`
//! §7, "a guard is an allowlist").
//!
//! `Database::table_slots` and `Database::partitioned_tables` are private, so
//! the compiler keeps every crate outside `core::database` off them (the
//! `compile_fail` doctest on [`super::slots`] shows it). Privacy does not
//! reach inside the module, so this reads every file under `src/` as tokens
//! (comments and doc text are not tokens) and checks:
//!
//! 1. The two map fields are named only in `slots.rs`, and in `mod.rs` by
//!    the struct and its constructor.
//! 2. The escape hatches `table_unlocked` and `each_table_unlocked`, which
//!    hand an executing statement a `Table` with no table lock, are called
//!    from exactly the functions listed in [`ESCAPES`], that many times
//!    each. B3b moves each caller to `table_for`; the list must then be
//!    empty but for the definitions.
//! 3. `table_for_tests` is named by no engine code (test files and
//!    `#[cfg(test)]` items may).
//! 4. Every lookup by name in `slots.rs` goes through `resolve`, the one
//!    place identifier case folding will drop in.
//!
//! All by name, so an unrelated local called `table_slots` fails too:
//! rename it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use proc_macro2::{TokenStream, TokenTree};
use quote::ToTokens;
use syn::visit::{self, Visit};

const SLOTS: &str = "core/database/slots.rs";
const MOD: &str = "core/database/mod.rs";
const EXEC: &str = "core/rql/executor.rs";

/// Where the map fields may be named outside `slots.rs`: `(file, fn or
/// "<items>" for outside any fn, count)`.
const MAP_FIELDS: &[(&str, &str, &str, usize)] = &[
    ("table_slots", MOD, "<items>", 1),
    // A dropped database, with no session left.
    ("table_slots", MOD, "let_go_of_tables", 1),
    ("table_slots", MOD, "try_new_named", 6),
    ("partitioned_tables", MOD, "<items>", 1),
    ("partitioned_tables", MOD, "let_go_of_tables", 1),
    ("partitioned_tables", MOD, "try_new_named", 1),
];

/// Every caller of the escape hatches `table_unlocked` and
/// `each_table_unlocked`, `(file, fn, count)`. B3b drained the executor, the
/// wire and the rebalance plan to `table_for` / `relation_for` /
/// `schema_view` (see [`FORMER_ESCAPES`]); B4 drained the last three (DROP's
/// internals, and the FK-sidecar walks `other_foreign_keys` and
/// `retarget_parent`) to [`HELD`]'s `table_held`, which asserts the ACCESS
/// EXCLUSIVE their statement took, and removed the hatches. Empty: a hatch
/// defined again, or called, fails here.
const ESCAPES: &[(&str, &str, usize)] = &[];

/// Every caller of `table_held`, `(file, fn, count)`: a DDL's internals
/// reaching a table under the ACCESS EXCLUSIVE their statement took (the
/// accessor debug-asserts it and never waits), each with its reason.
const HELD: &[(&str, &str, usize)] = &[
    // The definition.
    ("core/database/table_for.rs", "table_held", 1),
    // DROP's own table, under the AE `execute_drop_table` (or a parent's
    // drop, for a shadow table) took on the name.
    (MOD, "drop_table_to_depth", 1),
    // A reload's old instance (§7 steps 1-2), under the AE its DDL took.
    ("core/database/reload.rs", "reload_plain_with_instance", 1),
    // RENAME's and MOVE's own table, retired under their AE.
    ("core/database/reload.rs", "retire_current", 1),
    // A test probe at the reload's steps (compiled into test builds only).
    ("core/database/reload.rs", "reached", 1),
    // The FK children a parent's ADD/DROP/RENAME COLUMN or RENAME TO
    // rewrites, under the AE `executor::alter_lock_set` took on each
    // (finding L11).
    ("core/rql/column_declarations.rs", "other_foreign_keys", 1),
    ("core/rql/column_declarations.rs", "retarget_parent", 1),
    // The plain table ALTER ... PARTITION BY converts, under the AE
    // `run_conversion` took on the name.
    ("core/database/partitioned_convert.rs", "convert_to_partitioned", 1),
];

/// The callers B3b moved off the escape hatches, `(file, fn)`, each with the
/// lock-taking (or lock-free metadata) accessor it uses now. Pinned so a
/// former caller cannot drift back to an unlocked path quietly: each must
/// name at least one of `table_for`, `relation_for` or `tables_for` (it
/// locks), or be one of the schema-only readers that read under the
/// statement's lock set through `schema_view`.
const FORMER_ESCAPES: &[(&str, &str, &str)] = &[
    (EXEC, "apply_conflict_update", "table_for"),
    (EXEC, "check_conflict_target_infers_a_key", "schema_view"),
    (EXEC, "check_foreign_keys", "table_for"),
    (EXEC, "default_literal_for", "schema_view"),
    (EXEC, "delete_using_join", "table_for"),
    // B5: the lookup moved to its own fn, called twice (before and under
    // the shadow's DDL latch).
    (EXEC, "resolve_shadow_column", "table_for"),
    // `execute_alter_table_action` asks only what a block's snapshot is to
    // read after the change; the change, and its lock, are this fn's.
    (EXEC, "alter_table_action", "table_for"),
    (EXEC, "execute_create_index", "table_for"),
    (EXEC, "execute_create_path_index", "table_for"),
    (EXEC, "execute_drop_index", "table_for"),
    (EXEC, "execute_drop_unique_index", "table_for"),
    (EXEC, "execute_drop_path_index", "table_for"),
    // A join is attempted a page of its first relation at a time
    // (`execute_join`), and each attempt, which takes the statement's locks
    // and reads its relations, is this fn.
    (EXEC, "execute_join_with", "relation_for"),
    (EXEC, "execute_prepared_rows", "relation_for"),
    (EXEC, "execute_with_need_inner", "table_for"),
    // B8b: the INSERT arm resolves its target once, under ROW EXCLUSIVE, and
    // hands the schema to the steps that read it (`SCHEMA_FROM_CALLER`).
    (EXEC, "execute_with_need_inner", "relation_for"),
    (EXEC, "existing_rows_break_unique", "table_for"),
    (EXEC, "insert_loaded_row", "table_for"),
    (EXEC, "load_json_document", "table_for"),
    (EXEC, "lock_selected_rows", "table_for"),
    (EXEC, "prevalidate_foreign_keys", "table_for"),
    (EXEC, "query_output_scales", "schema_view"),
    // `relation_for_check` is `relation_for` (the lock) with the read kept
    // out of a serializable transaction's read set.
    (EXEC, "referenced_values_now", "relation_for_check"),
    (EXEC, "refuse_write_to_locked_rows", "table_for"),
    // B5: both rewrites go through `rewrite_rows_filling`, which confirms the
    // statement's ACCESS EXCLUSIVE and reads inside the reload.
    (EXEC, "rewrite_rows_filling", "table_for"),
    (EXEC, "star_output_types", "schema_view"),
    (EXEC, "update_from_join", "table_for"),
    ("core/storage/relocate.rs", "plan", "schema_view"),
];

/// Former escape callers that take no table at all since B8b: they read
/// only the schema their caller (the INSERT arm, under the ROW EXCLUSIVE its
/// `relation_for` took) hands them. Pinned the other way round: each names no
/// lookup, locking or not, and no escape hatch, so none can drift back to
/// reading a table of its own.
const SCHEMA_FROM_CALLER: &[(&str, &str)] = &[
    (EXEC, "generated_inputs"),
    (EXEC, "with_generated_values"),
    (EXEC, "supply_insert_column_list"),
];

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for e in std::fs::read_dir(dir).unwrap() {
        let path = e.unwrap().path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|x| x == "rs") {
            out.push(path);
        }
    }
}

/// `src/`'s files, relative with forward slashes, and their text.
fn sources() -> Vec<(String, String)> {
    let src = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&src, &mut files);
    assert!(
        files.len() > 100,
        "found only {} files under {}",
        files.len(),
        src.display()
    );
    files
        .into_iter()
        .map(|path| {
            let rel = path
                .strip_prefix(&src)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let text = std::fs::read_to_string(&path).unwrap();
            (rel, text)
        })
        .collect()
}

/// How many times `name` occurs as an identifier in `tokens`, at any depth.
fn count_ident(tokens: TokenStream, name: &str) -> usize {
    tokens
        .into_iter()
        .map(|t| match t {
            TokenTree::Ident(i) => (i.to_string().trim_start_matches("r#") == name) as usize,
            TokenTree::Group(g) => count_ident(g.stream(), name),
            _ => 0,
        })
        .sum()
}

/// Where `ident` occurs in `file`: each fn (by name, nested fns counted in
/// their own entry, not their parent's) and `"<items>"` for what is outside
/// every fn.
fn occurrences(file: &syn::File, ident: &str) -> BTreeMap<String, usize> {
    struct Walk<'i> {
        ident: &'i str,
        /// (fn name, inclusive count, sum of direct children's inclusive).
        stack: Vec<(String, usize, usize)>,
        out: BTreeMap<String, usize>,
        top: usize,
    }
    impl Walk<'_> {
        fn enter(&mut self, name: String, tokens: TokenStream, inner: impl FnOnce(&mut Self)) {
            let inclusive = count_ident(tokens, self.ident);
            self.stack.push((name, inclusive, 0));
            inner(self);
            let (name, inclusive, children) = self.stack.pop().unwrap();
            match self.stack.last_mut() {
                Some(parent) => parent.2 += inclusive,
                None => self.top += inclusive,
            }
            if inclusive > children {
                *self.out.entry(name).or_default() += inclusive - children;
            }
        }
    }
    impl<'ast> Visit<'ast> for Walk<'_> {
        fn visit_item_fn(&mut self, f: &'ast syn::ItemFn) {
            self.enter(f.sig.ident.to_string(), f.to_token_stream(), |w| {
                visit::visit_item_fn(w, f)
            });
        }
        fn visit_impl_item_fn(&mut self, f: &'ast syn::ImplItemFn) {
            self.enter(f.sig.ident.to_string(), f.to_token_stream(), |w| {
                visit::visit_impl_item_fn(w, f)
            });
        }
        fn visit_trait_item_fn(&mut self, f: &'ast syn::TraitItemFn) {
            self.enter(f.sig.ident.to_string(), f.to_token_stream(), |w| {
                visit::visit_trait_item_fn(w, f)
            });
        }
    }
    let mut walk = Walk {
        ident,
        stack: Vec::new(),
        out: BTreeMap::new(),
        top: 0,
    };
    walk.visit_file(file);
    let total = count_ident(file.to_token_stream(), ident);
    if total > walk.top {
        walk.out.insert("<items>".to_string(), total - walk.top);
    }
    walk.out
}

fn parse(rel: &str, text: &str) -> syn::File {
    syn::parse_file(text).unwrap_or_else(|e| panic!("{rel}: {e}"))
}

/// Whether the file is test code throughout.
fn is_test_file(rel: &str) -> bool {
    rel.ends_with("tests.rs") || rel.contains("/tests/") || rel.ends_with("test_support.rs")
}

/// Whether `attrs` mark an item as test-only: `#[cfg(test)]` (alone, not
/// under `not`), `#[test]` or `#[tokio::test]`.
fn test_only(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|a| {
        let path = a.path();
        if path.is_ident("test") || path.segments.last().is_some_and(|s| s.ident == "test") {
            return true;
        }
        if path.is_ident("cfg") {
            let tokens = a.meta.to_token_stream().to_string().replace(' ', "");
            return tokens == "cfg(test)";
        }
        false
    })
}

/// `file` with its test-only items removed, as tokens.
fn engine_tokens(file: &syn::File) -> TokenStream {
    fn strip_items(items: &mut Vec<syn::Item>) {
        items.retain(|item| {
            let attrs: &[syn::Attribute] = match item {
                syn::Item::Fn(f) => &f.attrs,
                syn::Item::Mod(m) => &m.attrs,
                syn::Item::Impl(i) => &i.attrs,
                syn::Item::Use(u) => &u.attrs,
                syn::Item::Const(c) => &c.attrs,
                syn::Item::Static(s) => &s.attrs,
                syn::Item::Struct(s) => &s.attrs,
                _ => &[],
            };
            !test_only(attrs)
        });
        for item in items.iter_mut() {
            match item {
                syn::Item::Mod(m) => {
                    if let Some((_, inner)) = m.content.as_mut() {
                        strip_items(inner);
                    }
                }
                syn::Item::Impl(i) => i.items.retain(|ii| match ii {
                    syn::ImplItem::Fn(f) => !test_only(&f.attrs),
                    _ => true,
                }),
                _ => {}
            }
        }
    }
    let mut file = file.clone();
    strip_items(&mut file.items);
    file.to_token_stream()
}

/// 1: the maps are named only in `slots.rs`, and where [`MAP_FIELDS`] says.
#[test]
fn the_table_maps_are_named_only_by_the_slot_primitives() {
    let mut seen = Vec::new();
    for (rel, text) in sources() {
        if rel == SLOTS {
            continue;
        }
        for field in ["table_slots", "partitioned_tables"] {
            if !text.contains(field) {
                continue;
            }
            for (at, n) in occurrences(&parse(&rel, &text), field) {
                seen.push((field, rel.clone(), at, n));
            }
        }
    }
    let expected: Vec<(&str, String, String, usize)> = MAP_FIELDS
        .iter()
        .map(|(f, r, a, n)| (*f, r.to_string(), a.to_string(), *n))
        .collect();
    let mut seen_sorted: Vec<_> = seen
        .iter()
        .map(|(f, r, a, n)| (*f, r.clone(), a.clone(), *n))
        .collect();
    seen_sorted.sort();
    let mut expected_sorted = expected.clone();
    expected_sorted.sort();
    assert_eq!(
        seen_sorted, expected_sorted,
        "a table map is named outside the slot primitives (core/database/slots.rs): go through \
         schema_view, relation, has_table or an escape hatch instead"
    );
}

/// B4: `table_held`'s callers are exactly [`HELD`].
#[test]
fn the_held_accessor_has_exactly_the_listed_callers() {
    let mut seen: Vec<(String, String, usize)> = Vec::new();
    for (rel, text) in sources() {
        if is_test_file(&rel) || !text.contains("table_held") {
            continue;
        }
        for (at, n) in occurrences(&parse(&rel, &text), "table_held") {
            seen.push((rel.clone(), at, n));
        }
    }
    seen.sort();
    let mut expected: Vec<(String, String, usize)> =
        HELD.iter().map(|(r, f, n)| (r.to_string(), f.to_string(), *n)).collect();
    expected.sort();
    assert_eq!(
        seen, expected,
        "table_held's callers changed: it hands a DDL's internals a table under the ACCESS EXCLUSIVE \
         their statement took; executing code takes table_for"
    );
}

/// 2: the escape hatches' callers are exactly [`ESCAPES`].
#[test]
fn the_escape_hatches_have_exactly_the_listed_callers() {
    let mut seen: Vec<(String, String, usize)> = Vec::new();
    for (rel, text) in sources() {
        if !text.contains("table_unlocked") {
            continue;
        }
        let file = parse(&rel, &text);
        let mut per_fn: BTreeMap<String, usize> = BTreeMap::new();
        for ident in ["table_unlocked", "each_table_unlocked"] {
            for (at, n) in occurrences(&file, ident) {
                *per_fn.entry(at).or_default() += n;
            }
        }
        for (at, n) in per_fn {
            seen.push((rel.clone(), at, n));
        }
    }
    seen.sort();
    let mut expected: Vec<(String, String, usize)> = ESCAPES
        .iter()
        .map(|(r, f, n)| (r.to_string(), f.to_string(), *n))
        .collect();
    expected.sort();
    let listing: String = seen
        .iter()
        .map(|(r, f, n)| format!("    ({r:?}, {f:?}, {n}),\n"))
        .collect();
    assert_eq!(
        seen, expected,
        "the escape hatches' callers changed. A new caller takes a table with no lock: use \
         schema_view for metadata, or (from B3b) table_for. Found:\n{listing}"
    );
}

/// 3: `table_for_tests` is for code outside the engine.
#[test]
fn the_test_accessor_is_never_called_by_the_engine() {
    let mut callers = Vec::new();
    for (rel, text) in sources() {
        if is_test_file(&rel) || !text.contains("table_for_tests") {
            continue;
        }
        let n = count_ident(engine_tokens(&parse(&rel, &text)), "table_for_tests");
        let allowed = (rel == SLOTS) as usize; // its definition
        if n != allowed {
            callers.push((rel, n));
        }
    }
    assert!(
        callers.is_empty(),
        "engine code calls table_for_tests: {callers:?}"
    );
}

/// 4: each fn of `slots.rs` that looks a map up (`get`, `contains_key`)
/// does so through `resolve`, except a walk over the map's own keys and
/// the resolver's own exact-spelling check (`is_exact_key`, which
/// `folded_key` asks so a name that is itself registered is not scanned
/// for under another spelling), the catalogue-bit upkeep (engine
/// catalogue tables are only ever registered under their own names), and
/// `relation_for`'s exact-spelling fast path (`slot_exactly`,
/// `is_partitioned_exactly`), which falls back to the resolving lookups
/// whenever it misses, and the express lane's handle of a partitioned
/// table (`partitioned_exactly`), made for the name a learned statement
/// already resolved.
#[test]
fn every_lookup_by_name_goes_through_resolve() {
    const KEY_WALKS: &[&str] = &[
        "relation_names",
        "is_exact_key",
        "note_catalogue_change",
        "slot_exactly",
        "is_partitioned_exactly",
        "partitioned_exactly",
    ];
    fn looks_up(tokens: TokenStream) -> bool {
        let flat: Vec<TokenTree> = tokens.into_iter().collect();
        flat.windows(3).any(|w| match (&w[0], &w[1], &w[2]) {
            (TokenTree::Ident(map), TokenTree::Punct(dot), TokenTree::Ident(op)) => {
                (map == "table_slots" || map == "partitioned_tables")
                    && dot.as_char() == '.'
                    && (op == "get" || op == "contains_key")
            }
            _ => false,
        }) || flat
            .iter()
            .any(|t| matches!(t, TokenTree::Group(g) if looks_up(g.stream())))
    }
    let text = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("src")
            .join(SLOTS),
    )
    .unwrap();
    let file = parse(SLOTS, &text);
    let mut lookups = Vec::new();
    let mut unresolved = Vec::new();
    for item in &file.items {
        let syn::Item::Impl(imp) = item else { continue };
        for ii in &imp.items {
            let syn::ImplItem::Fn(f) = ii else { continue };
            let body = f.block.to_token_stream();
            if !looks_up(body.clone()) {
                continue;
            }
            let name = f.sig.ident.to_string();
            lookups.push(name.clone());
            if !KEY_WALKS.contains(&name.as_str()) && count_ident(body, "resolve") == 0 {
                unresolved.push(name);
            }
        }
    }
    for known in [
        "slot",
        "schema_view",
        "relation",
        "has_table",
        "partitioned_table",
        "is_exact_key",
    ] {
        assert!(
            lookups.iter().any(|l| l == known),
            "the reader missed `{known}`: {lookups:?}"
        );
    }
    assert!(
        unresolved.is_empty(),
        "these look a table name up without `resolve`, so case folding would miss them: {unresolved:?}"
    );
}

/// The readers themselves: a nested fn's use is its own, test-only items
/// are left out, and a lookup without `resolve` is seen.
#[test]
fn the_readers_attribute_uses_to_the_right_fn() {
    let src = r#"
        struct S { table_slots: u8 }
        impl S {
            fn outer(&self) -> u8 {
                fn inner(s: &S) -> u8 { s.table_slots + s.table_slots }
                inner(self) + self.table_slots
            }
        }
        #[cfg(test)]
        mod t { fn f(d: &D) { d.table_for_tests("x"); } }
        #[cfg(not(test))]
        fn g(d: &D) { d.table_for_tests("x"); }
    "#;
    let file = syn::parse_file(src).unwrap();
    let got = occurrences(&file, "table_slots");
    let want: BTreeMap<String, usize> = [
        ("<items>".to_string(), 1),
        ("inner".to_string(), 2),
        ("outer".to_string(), 1),
    ]
    .into_iter()
    .collect();
    assert_eq!(got, want);
    assert_eq!(
        count_ident(engine_tokens(&file), "table_for_tests"),
        1,
        "only g's call is engine code"
    );
}

/// The DDL key rule (B3a review, owner's ask 2): every function that takes a
/// slot out of the maps (`take_table`, `take_partitioned`: DROP, RENAME,
/// MOVE, ALTER's reload) asks `resolve_key` first, and the registration
/// primitives store `canonical_key`'s spelling, so when identifier case
/// folding lands in `resolve` a mutator removes exactly the slot a lookup by
/// the same name finds, and CREATE registers the name lookups fold to. Today
/// both are the identity; this pins the routing, by name, so a new mutator
/// that skips it fails here.
#[test]
fn every_ddl_mutator_resolves_its_key_first() {
    /// The functions that take a slot out, with where they live.
    const MUTATORS: &[(&str, &str)] = &[
        (MOD, "drop_table_to_depth"),
        (MOD, "move_table_to_backend"),
        ("core/database/reload.rs", "reload_plain_with_instance"),
        ("core/database/reload.rs", "reopen_fresh"),
        ("core/database/partitioned_ddl.rs", "reinstall_partitioned"),
        (MOD, "rename_table"),
        ("core/database/partitioned.rs", "drop_partitioned"),
        ("core/database/partitioned_convert.rs", "convert_to_partitioned"),
    ];
    let mut takers: Vec<(String, String)> = Vec::new();
    let mut unresolved = Vec::new();
    for (rel, text) in sources() {
        if rel == SLOTS || !rel.starts_with("core/database/") || is_test_file(&rel) {
            continue;
        }
        if !text.contains("take_table") && !text.contains("take_partitioned") {
            continue;
        }
        let file = parse(&rel, &text);
        let mut takes: BTreeMap<String, usize> = occurrences(&file, "take_table");
        for (at, n) in occurrences(&file, "take_partitioned") {
            *takes.entry(at).or_default() += n;
        }
        let resolves = occurrences(&file, "resolve_key");
        for (at, _) in takes {
            if !resolves.contains_key(&at) {
                unresolved.push(format!("{rel}::{at}"));
            }
            takers.push((rel.clone(), at));
        }
    }
    takers.sort();
    let mut expected: Vec<(String, String)> = MUTATORS
        .iter()
        .map(|(r, f)| (r.to_string(), f.to_string()))
        .collect();
    expected.sort();
    assert_eq!(
        takers, expected,
        "the set of DDL mutators changed: a new one must call resolve_key before it takes a slot \
         out, and be listed here"
    );
    assert!(
        unresolved.is_empty(),
        "these take a slot out without resolve_key, so under case folding they would remove a \
         different key than a lookup finds: {unresolved:?}"
    );

    // Registration stores the canonical spelling.
    let text = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src").join(SLOTS),
    )
    .unwrap();
    let file = parse(SLOTS, &text);
    let canon = occurrences(&file, "canonical_key");
    for installer in ["install_table", "install_partitioned"] {
        assert!(
            canon.get(installer).is_some_and(|n| *n > 0),
            "{installer} must register canonical_key's spelling: {canon:?}"
        );
    }
}

/// How many times `.name(` occurs as a method call in `tokens`, any depth.
fn method_calls(tokens: TokenStream, name: &str) -> usize {
    let flat: Vec<TokenTree> = tokens.into_iter().collect();
    let here = flat
        .windows(3)
        .filter(|w| {
            matches!((&w[0], &w[1], &w[2]),
                (TokenTree::Punct(dot), TokenTree::Ident(m), TokenTree::Group(g))
                    if dot.as_char() == '.' && m == name
                        && g.delimiter() == proc_macro2::Delimiter::Parenthesis)
        })
        .count();
    here + flat
        .iter()
        .map(|t| match t {
            TokenTree::Group(g) => method_calls(g.stream(), name),
            _ => 0,
        })
        .sum::<usize>()
}

/// B3b: every former escape caller now locks (or reads only metadata, under
/// the statement's set, through `schema_view`), and the executor never asks
/// `relation` (which takes no lock) for a table it executes against:
/// `relation_for` instead.
#[test]
fn every_former_escape_caller_now_locks() {
    let mut missing = Vec::new();
    let all = sources();
    let mut parsed: BTreeMap<&str, syn::File> = BTreeMap::new();
    for (rel, _, _) in FORMER_ESCAPES {
        if !parsed.contains_key(rel) {
            let text = &all.iter().find(|(r, _)| r == rel).unwrap_or_else(|| panic!("{rel} is gone")).1;
            parsed.insert(rel, parse(rel, text));
        }
    }
    for (rel, func, accessor) in FORMER_ESCAPES {
        let file = &parsed[rel];
        let uses = occurrences(file, accessor);
        if !uses.contains_key(*func) {
            missing.push(format!("{rel}::{func} (expected {accessor})"));
        }
        // A locking caller must not keep an unlocked path beside the lock.
        for hatch in ["table_unlocked", "each_table_unlocked"] {
            if occurrences(file, hatch).contains_key(*func) {
                missing.push(format!("{rel}::{func} still calls {hatch}"));
            }
        }
    }
    for (rel, func) in SCHEMA_FROM_CALLER {
        let file = parsed.entry(rel).or_insert_with(|| {
            let text = &all.iter().find(|(r, _)| r == rel).unwrap_or_else(|| panic!("{rel} is gone")).1;
            parse(rel, text)
        });
        for name in [
            "table_unlocked",
            "each_table_unlocked",
            "table_for",
            "relation_for",
            "tables_for",
            "relation",
            "slot",
            "schema_view",
        ] {
            if occurrences(file, name).contains_key(*func) {
                missing.push(format!("{rel}::{func} reads a table of its own ({name})"));
            }
        }
    }
    assert!(missing.is_empty(), "former escape callers that no longer lock: {missing:?}");

    let n = method_calls(engine_tokens(&parsed[EXEC]), "relation");
    assert_eq!(n, 0, "the executor asks `relation` (no lock) {n} times: use `relation_for`");
}

/// `Slot` hands out a `Table`, so only the slot primitives and `table_for`
/// (which loads it after the lock) may ask for one.
#[test]
fn only_table_for_loads_a_slot() {
    let mut callers = Vec::new();
    for (rel, text) in sources() {
        if is_test_file(&rel) || rel == SLOTS || !text.contains(".slot(") {
            continue;
        }
        let file = parse(&rel, &text);
        let n = method_calls(engine_tokens(&file), "slot");
        if n > 0 && rel != "core/database/table_for.rs" {
            callers.push((rel, n));
        }
    }
    assert!(callers.is_empty(), "a Slot is loaded outside table_for: {callers:?}");
}

/// Every place a part of a statement's work leaves the check made as a
/// relation is opened (`core::rights`), `(file, fn, count)`: the engine's own
/// steps, each named by a `rights::Step`. A step's SQL holds nothing a client
/// wrote but values.
const ENGINE_STEPS: &[(&str, &str, usize)] = &[
    // The definition.
    ("core/rights.rs", "engine_step", 1),
    // The other side of a key.
    ("core/database/table_for.rs", "relation_for_check", 1),
    (EXEC, "on_delete_of_one_column", 1),
    (EXEC, "on_update_of_one_column", 1),
    ("core/rql/fk_composite.rs", "run_action", 1),
    // The keys a DDL drops, or checks again.
    (EXEC, "drop_keys_depending_on_constraint", 1),
    (EXEC, "drop_dependent_foreign_keys", 1),
    (EXEC, "retype_numeric", 1),
    // The other table of a key whose side here has a new expression.
    ("core/rql/set_expression.rs", "keys_hold", 1),
    // The readers of the emptied table's own sequence: no row is read.
    (EXEC, "execute_truncate", 1),
    // A JSON column's shadow rows, stored and read by their parent's.
    (EXEC, "execute_join_with", 1),
    (EXEC, "execute_query_rows_body", 1),
    (EXEC, "hydrate_json_columns", 1),
    (EXEC, "hydrate_json_in_returning", 1),
    (EXEC, "json_default_reference", 2),
    (EXEC, "rewrite_json_values", 2),
    // VACUUM's tables, asked about one by one before it.
    (EXEC, "vacuum_lock", 2),
    (EXEC, "execute_with_need_inner", 1),
    // A ledger statement's, after its own check.
    (EXEC, "execute_ledger_statement", 2),
    // The engine's own catalogues, by the statements it wrote.
    (EXEC, "refuse_settled", 1),
    ("core/rql/catalog_model.rs", "roles", 1),
    ("core/rql/comments.rs", "run", 2),
    ("core/rql/declared_indexes.rs", "run", 2),
    ("core/rql/declared_partitions.rs", "run", 1),
    ("core/rql/functions.rs", "run", 1),
    ("core/rql/policies.rs", "run", 2),
    ("core/rql/privileges.rs", "run", 1),
    ("core/rql/sequence_catalog.rs", "run", 1),
    ("core/rql/triggers.rs", "run", 1),
    ("core/rql/user_types.rs", "run", 1),
    ("core/rql/views.rs", "run", 1),
    // Rows moved into row groups as a columnar table is read.
    ("core/columnar/exec/mod.rs", "answer_taken", 1),
    // The types of a columnar table's columns; no row is read.
    ("core/columnar/exec/mod.rs", "describe", 1),
    // The catalogue views a described statement names, built for it.
    ("pgwire.rs", "describe_resolved", 2),
];

/// Every caller of `relation_for_check`, which asks for no right: what it
/// opens is the other side of a key, or a counter's own column.
const UNASKED_LOOKUPS: &[(&str, &str, usize)] = &[
    ("core/database/table_for.rs", "relation_for_check", 1),
    (EXEC, "referenced_values_now", 1),
    (EXEC, "raise_sequences", 1),
    ("core/rql/fk_composite.rs", "tuples_now_fut", 1),
];

/// Every query that finds the rows of a write's target, which is read by the
/// right to write it.
const FINDS: &[(&str, &str, usize)] = &[
    ("core/rights.rs", "finding_rows_of", 1),
    (EXEC, "apply_conflict_update", 1),
    // (The second of a joined write asks for the kinds of the same cells.)
    (EXEC, "delete_using_join", 2),
    (EXEC, "refuse_write_to_locked_rows", 1),
    (EXEC, "rows_there", 1),
    (EXEC, "update_from_join", 2),
    (EXEC, "upserted_key_after", 1),
];

/// Where the pgwire front end hands the executor something to run, by the
/// entry's name, COPY's lane (`copy/bulk.rs`) with it. Each is inside
/// `rights::held` but those at the end, which say why: with no scope an open
/// is not asked about, and nothing says so as it runs (`rights::OPENS`).
const HAND_OVERS: &[(&str, &str, &str, usize)] = &[
    ("execute_in_txn", "pgwire.rs", "execute_prepared", 1),
    ("execute_in_txn", "pgwire.rs", "run_learned_write", 1),
    ("execute_in_txn", "pgwire.rs", "run_single_statement", 1),
    ("execute_in_txn", "pgwire.rs", "execute_single_statement_inner", 1),
    ("execute_with_sync", "pgwire.rs", "execute_prepared", 1),
    ("execute_with_sync", "pgwire.rs", "run_learned_write", 1),
    ("execute_with_sync", "pgwire.rs", "execute_single_statement_inner", 1),
    // The locks of a view's `FOR UPDATE`, by a LOCK TABLE the engine wrote: the
    // view's owner may take what the role may not. The role was asked by then.
    ("execute_in_txn", "pgwire/view_locks.rs", "lock_whole", 1),
    // (`defer_drops` notes them for the peers; its callers hold it.)
    ("block_drop_defer", "pgwire.rs", "defer_drops", 1),
    ("defer_drops", "pgwire.rs", "defer_drops", 1),
    ("defer_drops", "pgwire.rs", "guarded_deferral", 1),
    ("defer_drops", "pgwire/view_statements.rs", "run_ddl_held", 1),
    ("materialize_derived", "pgwire.rs", "run_single_statement", 1),
    ("substitute_in_subqueries", "pgwire.rs", "execute_single_statement_inner", 1),
    ("try_run_described", "pgwire.rs", "run_single_statement", 1),
    // The locks of a statement that runs in parts, taken ahead of them.
    ("lock_statement_set", "pgwire.rs", "run_single_statement", 1),
    ("lock_statement_set", "pgwire/declared_partition_statements.rs", "rewrite_once", 2),
    ("lock_statement_set", "pgwire/view_statements.rs", "expand_and_lock", 1),
    // A DROP TABLE's, taken before what goes with the tables does.
    ("lock_statement_set", "pgwire.rs", "guarded_drop", 1),
    // The rows of a COPY, or of an INSERT … SELECT into a columnar table
    // (`load` holds it).
    ("relation_for", "pgwire/copy/bulk.rs", "write", 1),
    // The rows moved as a columnar table is read, and the files behind a
    // column file's COPY and partition commands: after the statement's own
    // check, outside any scope.
    ("relation_for", "pgwire/declared_partition_statements/analytics.rs", "move_waiting_once", 1),
    ("relation_for", "pgwire/declared_partition_statements/crdb.rs", "plain", 1),
    // The marks of who writes a table; no row is read.
    ("relation_for", "pgwire/view_locks.rs", "passed", 1),
    // A statement's `WITH` items (held), and the catalogue views it names,
    // which the engine builds.
    ("materialize", "pgwire.rs", "run_single_statement", 2),
    ("materialize", "pgwire.rs", "describe_resolved", 2),
    // A session's temporary tables, emptied and dropped as it or its block
    // ends. (`pgwire.rs` has a function of its own called so.)
    ("run_statement", "pgwire/native_session.rs", "drop", 1),
    ("run_statement", "pgwire/temp_tables.rs", "drop_where", 1),
    // (A cursor's: `pgwire.rs`'s own.)
    ("run_statement", "pgwire/cursors.rs", "run_query", 1),
    // Literals into a temporary table made for this statement.
    ("run_statement", "pgwire/declared_partition_statements.rs", "kept_query", 1),
    ("run_statement", "pgwire.rs", "execute_recorded_inner", 3),
    ("run_statement", "pgwire.rs", "run_statement", 1),
    // Describes a statement (`describe_versioned` holds it), and sends none
    // of its rows.
    ("substitute_in_subqueries", "pgwire.rs", "describe_query_text", 1),
    // A block's drops, asked about when they were issued (`block_drop_defer`).
    ("execute_in_txn", "pgwire.rs", "run_deferred_drops", 1),
];

/// What pgwire calls by none of its files: an open of its own is one of
/// [`HAND_OVERS`]' `relation_for`.
const NOT_IN_PGWIRE: &[&str] = &["try_run", "matching_rows"];

/// Where pgwire takes a statement's locks ahead of its parts: the tables that
/// come of it are not used, and the parts ask for themselves.
const LOCKS_ALONE: &[(&str, &str, &str, usize)] = &[
    ("tables_for", "pgwire/declared_partition_statements.rs", "lock_with_partitions", 1),
    ("tables_for", "pgwire/declared_partition_statements.rs", "rewrite_once", 2),
    ("tables_for", "pgwire/declared_partition_statements.rs", "route_insert", 1),
    ("tables_for", "pgwire/view_writes.rs", "rewrite", 1),
    // (The module, for the name of a lock's mode: no open.)
    ("table_for", "pgwire/session_values.rs", "statistics_relation", 1),
    // (After its owner is asked about.)
    ("lock_names", "pgwire/alter_objects.rs", "switch_triggers", 1),
    ("lock_names", "pgwire/declared_partition_statements.rs", "lock_with_partitions", 1),
    ("lock_names", "pgwire/declared_partition_statements.rs", "rewrite_once", 1),
    ("lock_names", "pgwire/policy_paths.rs", "begin", 1),
    ("lock_names", "pgwire/rights_in_force.rs", "lock_all", 1),
    ("lock_names", "pgwire/trigger_exec.rs", "handle_trigger_statement", 1),
];

/// The same for the native front end, all of it in `core/database/mod.rs`:
/// `run_native_query_in` holds the two ways a statement is run, and what is
/// below runs inside that. (`run_native_query_for_tests` is the tests'.)
const NATIVE_HAND_OVERS: &[(&str, &str, &str, usize)] = &[
    ("run_native_query_in", MOD, "process_native_request_plain", 3),
    ("run_native_query_in", MOD, "run_native_query_in", 1),
    ("run_native_query_learning", MOD, "run_native_query_in", 1),
    // (Held, and looked at again under the locks.)
    ("run_native_query_learning", MOD, "run_native_in_force", 1),
    // (Its caller is inside what is held.)
    ("run_native_query_learning", MOD, "run_native_branch", 1),
    ("run_native_query_learning", MOD, "run_native_query_learning", 1),
    ("run_native_query", MOD, "run_native_query_in", 1),
    ("run_native_query", MOD, "run_native_query_learning", 3),
    ("run_native_query", MOD, "run_native_query", 1),
    ("run_native_query", MOD, "run_native_query_for_tests", 1),
    ("run_native_with_catalog", MOD, "run_native_query_body", 3),
    ("run_native_with_catalog", MOD, "run_native_materialized", 1),
    ("run_native_with_catalog", MOD, "run_native_with_catalog", 1),
    ("run_native_statement", MOD, "run_native_with_catalog", 2),
    ("run_native_statement", MOD, "run_native_statement", 1),
    ("execute_as", MOD, "run_native_learned", 1),
    ("execute_as", MOD, "run_native_statement", 1),
    // Its import.
    ("execute_as", MOD, "<items>", 1),
];

/// Every caller, in any file, of the columnar engine's ways in: pgwire's is
/// held, and the executor's runs inside what was handed to it.
const COLUMNAR_HAND_OVERS: &[(&str, &str, &str, usize)] = &[
    ("try_run_described", "core/columnar/exec/mod.rs", "try_run_described", 1),
    ("try_run_described", "pgwire.rs", "run_single_statement", 1),
    ("try_run", "core/columnar/exec/mod.rs", "try_run", 1),
    ("try_run", EXEC, "columnar_or_respelled", 1),
    ("try_run", EXEC, "execute_with_need_inner", 1),
];

/// How many times `module::name(` is called in `tokens`, any depth.
fn path_calls(tokens: TokenStream, module: &str, name: &str) -> usize {
    let flat: Vec<TokenTree> = tokens.into_iter().collect();
    let here = flat
        .windows(5)
        .filter(|w| {
            matches!((&w[0], &w[1], &w[2], &w[3], &w[4]),
                (TokenTree::Ident(m), TokenTree::Punct(a), TokenTree::Punct(b), TokenTree::Ident(n), TokenTree::Group(g))
                    if m == module && a.as_char() == ':' && b.as_char() == ':' && n == name
                        && g.delimiter() == proc_macro2::Delimiter::Parenthesis)
        })
        .count();
    here + flat
        .iter()
        .map(|t| match t {
            TokenTree::Group(g) => path_calls(g.stream(), module, name),
            _ => 0,
        })
        .sum::<usize>()
}

/// `name`'s callers outside test files, `(file, fn, count)`, sorted.
fn callers(name: &str, within: &str) -> Vec<(String, String, usize)> {
    let mut seen = Vec::new();
    for (rel, text) in sources() {
        if is_test_file(&rel) || !rel.starts_with(within) || !text.contains(name) {
            continue;
        }
        for (at, n) in occurrences(&parse(&rel, &text), name) {
            seen.push((rel.clone(), at, n));
        }
    }
    seen.sort();
    seen
}

/// The ways round the check made as a relation is opened are exactly those
/// listed, and so are the places a statement is handed to the executor.
#[test]
fn every_way_past_the_rights_of_an_open_is_listed() {
    let owned = |list: &[(&str, &str, usize)]| {
        let mut out: Vec<(String, String, usize)> = list.iter().map(|(r, f, n)| (r.to_string(), f.to_string(), *n)).collect();
        out.sort();
        out
    };
    // Every difference at once: one list after another took a build each.
    let mut wrong = Vec::new();
    let mut compare = |entry: &str, found: Vec<(String, String, usize)>, listed: Vec<(String, String, usize)>, why: &str| {
        let more: Vec<_> = found.iter().filter(|f| !listed.contains(f)).collect();
        let gone: Vec<_> = listed.iter().filter(|l| !found.contains(l)).collect();
        if !more.is_empty() || !gone.is_empty() {
            wrong.push(format!("{entry}: {why}\n  not listed: {more:?}\n  listed, not there: {gone:?}"));
        }
    };
    compare("engine_step", callers("engine_step", ""), owned(ENGINE_STEPS), "a step of the engine's own is asked for no right: say here why it needs none");
    compare("relation_for_check", callers("relation_for_check", ""), owned(UNASKED_LOOKUPS), "asks for no right: use relation_for");
    compare("finding_rows_of", callers("finding_rows_of", ""), owned(FINDS), "reads by the right to write: only to find the write's own rows");
    for (list, within) in [(HAND_OVERS, "pgwire"), (LOCKS_ALONE, "pgwire"), (NATIVE_HAND_OVERS, MOD), (COLUMNAR_HAND_OVERS, "")] {
        let entries: std::collections::BTreeSet<&str> = list.iter().map(|(entry, ..)| *entry).collect();
        for entry in entries {
            let listed: Vec<(&str, &str, usize)> = list.iter().filter(|(e, ..)| *e == entry).map(|(_, r, f, n)| (*r, *f, *n)).collect();
            compare(entry, callers(entry, within), owned(&listed), "hand it over inside `rights::held`, and list it here");
        }
    }
    for entry in NOT_IN_PGWIRE {
        compare(entry, callers(entry, "pgwire"), Vec::new(), "hand it over inside `rights::held`, and list it with the others");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    // `executor::execute` has too common a name to be told by it alone.
    let mut executes = Vec::new();
    for (rel, text) in sources() {
        if is_test_file(&rel) || !(rel.starts_with("pgwire") || rel == MOD) || !text.contains("execute(") {
            continue;
        }
        let n = path_calls(engine_tokens(&parse(&rel, &text)), "executor", "execute");
        if n > 0 {
            executes.push((rel, n));
        }
    }
    // (A directory lists its files in any order.)
    executes.sort();
    // An autocommit statement of the text path, held; and the engine's own DROP
    // of a table it made for a front end's session that is gone.
    assert_eq!(executes, [("pgwire.rs".to_string(), 1), ("pgwire/left_tables.rs".to_string(), 1)], "executor::execute: hand it over inside `rights::held`");
}
