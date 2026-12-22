//! The enterprise server (`rasterizeddb_server`) names the engine's features
//! one by one, so a feature new to the engine's defaults is missing there
//! until somebody adds it: the broker, the change stream and `search_text`
//! were each found missing by a user of the enterprise server.

/// Features of the engine's defaults the enterprise server leaves out on
/// purpose, each with its reason.
const LEFT_OUT: &[(&str, &str)] = &[("js_functions", "a preview; running users' JavaScript on shared servers is not decided")];

fn default_features(manifest: &str) -> Vec<String> {
    let line = manifest.lines().find(|l| l.starts_with("default = [")).expect("a `default = [` line");
    let list = line.split_once('[').and_then(|(_, r)| r.split_once(']')).expect("a list on one line").0;
    list.split(',').map(|f| f.trim().trim_matches('"').to_string()).filter(|f| !f.is_empty()).collect()
}

#[test]
fn the_enterprise_server_has_every_default_feature_of_the_engine() {
    let here = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    // Not there in a published copy of this crate.
    let Ok(server) = std::fs::read_to_string(here.join("../rasterizeddb_server/Cargo.toml")) else { return };
    let engine = std::fs::read_to_string(here.join("Cargo.toml")).expect("this crate's manifest");
    let (engine, defaults) = (default_features(&engine), default_features(&server));
    let missing: Vec<&String> = engine
        .iter()
        .filter(|f| !defaults.contains(f) && !LEFT_OUT.iter().any(|(name, _)| name == f))
        .collect();
    assert!(missing.is_empty(), "add to rasterizeddb_server's features and its defaults: {missing:?}");
    for feature in &engine {
        if defaults.contains(feature) {
            assert!(
                server.lines().any(|l| l.starts_with(&format!("{feature} = [")) && l.contains(&format!("\"rasterizeddb_core/{feature}\""))
                    || feature == "replication_certified" && l.contains("rasterizeddb_core/replication_certified")),
                "`{feature}` of rasterizeddb_server does not turn on the engine's"
            );
        }
    }
    for (name, _) in LEFT_OUT {
        assert!(engine.iter().any(|f| f == name) && !defaults.iter().any(|f| f == name), "`{name}` is no longer left out");
    }
}
