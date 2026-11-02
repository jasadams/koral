#![forbid(unsafe_code)]

use std::path::Path;

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let result = match args.as_slice() {
        [command] if command == "architecture" => xtask::audit(Path::new("Cargo.toml")),
        [command, flag, manifest] if command == "architecture" && flag == "--manifest-path" => {
            xtask::audit(Path::new(manifest))
        }
        _ => Err("usage: cargo xtask architecture [--manifest-path Cargo.toml]".into()),
    };
    match result {
        Ok(()) => println!("architecture: passed"),
        Err(error) => {
            eprintln!("architecture: {error}");
            std::process::exit(1);
        }
    }
}
