//! The `koral` command line over the composition root.

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let code = koral::cli::run_until_signalled(
        &args,
        &koral::builtin_engine(),
        &mut std::io::stdout(),
        &mut std::io::stderr(),
    );
    std::process::exit(code);
}
