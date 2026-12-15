//! `rasterizeddb_gateway`: see docs/gateway.md.

#![forbid(unsafe_code)]

fn main() {
    // `--supports handover`: exit 0 when this build hands over on SIGUSR2
    // (an update agent asks the binary that is running before it signals
    // it: a build without it would be stopped by the signal).
    if let Some(code) = rasterizeddb_gateway::supports(std::env::args().skip(1)) {
        std::process::exit(code);
    }
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let cfg = match rasterizeddb_gateway::config::Config::from_args(std::env::args().skip(1)) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
    if let Err(e) = rasterizeddb_gateway::run(cfg) {
        eprintln!("rasterizeddb_gateway: {e}");
        std::process::exit(1);
    }
}
