use std::sync::Arc;
use velox::config::Config;
use velox::server::Server;

fn main() {
    let cfg = match Config::from_args(std::env::args().skip(1)) {
        Ok(cfg) => cfg,
        Err(msg) => {
            eprintln!("{msg}");
            std::process::exit(1);
        }
    };

    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    runtime.enable_all();
    if cfg.threads > 0 {
        runtime.worker_threads(cfg.threads);
    }
    let runtime = runtime.build().expect("failed to build runtime");

    runtime.block_on(async move {
        let server = match Server::bootstrap(cfg) {
            Ok(s) => Arc::new(s),
            Err(e) => {
                eprintln!("[velox] startup failed: {e}");
                std::process::exit(1);
            }
        };

        if let Err(e) = server.run().await {
            eprintln!("[velox] fatal: {e}");
            std::process::exit(1);
        }
    });
}
