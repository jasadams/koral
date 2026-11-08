//! The `koral` command line over the composition root.

fn main() {
    // Paths and arguments must be UTF-8; anything else is a usage error, not a panic.
    let Ok(args) = std::env::args_os()
        .skip(1)
        .map(std::ffi::OsString::into_string)
        .collect::<Result<Vec<String>, _>>()
    else {
        eprintln!("koral: arguments must be valid UTF-8");
        std::process::exit(2);
    };
    let code = koral::cli::run_until_signalled(
        &args,
        &koral::builtin_engine(),
        &mut std::io::stdout(),
        &mut std::io::stderr(),
    );
    std::process::exit(code);
}
