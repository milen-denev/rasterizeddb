//! What a build writes its index snapshots by, as text: whether another
//! build loads them, or rebuilds every index, can be asked before an update.
//!
//! `rasterizeddb_core --supports snapshots` prints a build's own versions, and
//! `--supports snapshots=<versions>` ends with 0 when it loads what a build of
//! those versions wrote. A version this does not know, one it misses and one
//! that differs all answer no: the snapshots may still be refused one by one
//! at the open, for their tables' own reasons, never the other way round.

use super::{epoch_log, identity, index_section, marker, snapshot};
use crate::core::filter::persist;
use crate::core::index::{gin, key, paged};
use crate::core::{jsonb, text_search, vector, vector_graph};

/// The versions 1.2.9 writes by. A release that changes one rebuilds every
/// index at its first start: `RELEASES.md` has to say so.
pub const RELEASE_1_2_9: &str = "snapshot:1,identity:1,section:2,marker:1,epochs:1,keys:1,json_text:1,\
                                 gin_items:2,gin_hash:2,filters:1,filter_section:6,lexemes:1,languages:1,\
                                 elements:1,trigrams:1,vectors:2,graphs:1,runs:1";

/// Each part of the tuple, with this build's version of it and the oldest it
/// still reads.
fn parts() -> [(&'static str, u32, u32); 18] {
    // Trusted only when equal (`identity::VersionTuple`, and the shape hash,
    // which holds the five from `lexemes`). The last two are files of their
    // own beside the snapshot: a vector index's graph and a paged index's
    // runs, each built again when its version is another.
    let same = |name, version| (name, version, version);
    [
        same("snapshot", snapshot::SNAPSHOT_FORMAT_VER),
        same("identity", u32::from(identity::IDENTITY_FORMAT_VER)),
        ("section", u32::from(index_section::INDEX_SECTION_VER), u32::from(index_section::OLDEST_READ)),
        same("marker", marker::MARKER_FORMAT_VER),
        same("epochs", epoch_log::EPOCH_LOG_FORMAT_VER),
        same("keys", key::ENCODING_VERSION),
        same("json_text", jsonb::TEXT_RENDER_VERSION),
        same("gin_items", gin::ITEM_DERIVE_VERSION),
        same("gin_hash", gin::GIN_HASHER_ID),
        same("filters", persist::FILTER_DERIVE_VERSION),
        same("filter_section", u32::from(persist::FORMAT_VER)),
        same("lexemes", text_search::INDEX_DERIVE_VERSION),
        same("languages", text_search::LANGUAGE_DERIVE_VERSION),
        same("elements", jsonb::ELEMENT_DERIVE_VERSION),
        same("trigrams", jsonb::TRIGRAM_DERIVE_VERSION),
        same("vectors", vector::ANN_DERIVE_VERSION),
        same("graphs", vector_graph::SAVED_VERSION),
        same("runs", paged::RUN_VERSION),
    ]
}

/// This build's versions: `name:version`, separated by commas.
pub fn tuple() -> String {
    parts().iter().map(|(name, version, _)| format!("{name}:{version}")).collect::<Vec<_>>().join(",")
}

/// Whether this build loads the snapshots a build of the versions `theirs`
/// wrote, or why it would rebuild them.
pub fn loads(theirs: &str) -> Result<(), String> {
    let ours = parts();
    let mut seen = [false; 18];
    for part in theirs.trim().split(',') {
        let (name, version) = part.trim().split_once(':').ok_or_else(|| format!("\"{part}\" is not name:version"))?;
        let version: u32 = version.parse().map_err(|_| format!("\"{part}\" has no version number"))?;
        let at = ours
            .iter()
            .position(|(ours, _, _)| *ours == name)
            .ok_or_else(|| format!("this build knows nothing of \"{name}\""))?;
        if std::mem::replace(&mut seen[at], true) {
            return Err(format!("\"{name}\" is there twice"));
        }
        let (_, newest, oldest) = ours[at];
        if !(oldest..=newest).contains(&version) {
            return Err(format!("\"{name}\" is {version} there and {newest} here"));
        }
    }
    match seen.iter().position(|seen| !seen) {
        Some(at) => Err(format!("\"{}\" is not said", ours[at].0)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The release check: this build loads what the release before it wrote,
    /// and that one what this one writes, for a rollback. When a version has
    /// to change, this test is changed with it, knowingly.
    #[test]
    fn an_update_from_the_last_release_rebuilds_no_index_and_neither_does_going_back() {
        assert_eq!(loads(RELEASE_1_2_9), Ok(()));
        assert_eq!(tuple(), RELEASE_1_2_9, "1.2.9 would rebuild what this build writes");
    }

    #[test]
    fn a_build_loads_its_own_snapshots() {
        assert_eq!(loads(&tuple()), Ok(()));
        assert_eq!(loads(&format!(" {} \n", tuple())), Ok(()));
    }

    #[test]
    fn a_part_that_differs_is_missing_or_unknown_is_refused() {
        let all = tuple();
        for (name, version, oldest) in parts() {
            let with = |other: u32| all.replace(&format!("{name}:{version}"), &format!("{name}:{other}"));
            // `filters:` is no part of `filter_section:`, nor any other name of
            // another: each is replaced once.
            assert_eq!(all.matches(&format!("{name}:{version}")).count(), 1, "{name}");
            assert!(loads(&with(version + 1)).unwrap_err().contains(name), "{name}, newer");
            assert!(loads(&with(oldest - 1)).unwrap_err().contains(name), "{name}, older");
            assert_eq!(loads(&with(oldest)), Ok(()), "{name}, the oldest read");
            let without: Vec<&str> = all.split(',').filter(|p| !p.starts_with(&format!("{name}:"))).collect();
            assert!(loads(&without.join(",")).unwrap_err().contains(name), "{name}, not said");
        }
        assert!(loads(&format!("{all},later:1")).is_err());
        assert!(loads(&format!("{all},keys:1")).is_err());
        for text in ["", "1.2.9", "keys", "keys:", "keys:x", ",", "snapshot:1"] {
            assert!(loads(text).is_err(), "{text:?}");
        }
    }
}
