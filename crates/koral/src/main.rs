#![forbid(unsafe_code)]
fn main() {
    let result = (|| -> koral_types::Result<()> {
        let args = std::env::args_os().collect::<Vec<_>>();
        if args.len() != 2 {
            return Err("usage: koral /absolute/job-config.json".into());
        }
        let file = std::fs::File::open(&args[1])?;
        if file.metadata()?.len() > 1024 * 1024 {
            return Err("job config bound exceeded".into());
        }
        let job: koral::Job = serde_json::from_reader(file)?;
        let frontier = koral::run(job)?;
        println!(
            "completed={} accepted={} checkpoint={}",
            frontier.completed, frontier.sequence, frontier.checkpoint
        );
        Ok(())
    })();
    if let Err(error) = result {
        eprintln!("koral: {error}");
        std::process::exit(1);
    }
}
