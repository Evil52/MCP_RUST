//! Process arguments shared with the offline demo. No application services.
use std::io::{self, Write as _};

/// Handle the standalone version probe before configuration or I/O to any
/// service. The binary name comes from Cargo. Never trust or display `argv[0]`.
pub fn runtime_arguments(binary: &str) -> io::Result<Option<Vec<String>>> {
    let args = parse(pico_args::Arguments::from_env())?;
    if args.is_none() {
        writeln!(
            io::stdout().lock(),
            "{binary} {}",
            env!("CARGO_PKG_VERSION")
        )?;
    }
    Ok(args)
}

pub fn parse(mut args: pico_args::Arguments) -> io::Result<Option<Vec<String>>> {
    let version = args.contains("--version");
    let rest = args.finish();
    if version {
        if rest.is_empty() {
            return Ok(None);
        }
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--version must be used alone",
        ));
    }

    // Consume each OS string once. Preserve ordering, repeated options and
    // spelling for each command's grammar, without echoing invalid bytes.
    rest.into_iter()
        .map(|value| {
            value.into_string().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "arguments must be valid Unicode",
                )
            })
        })
        .collect::<io::Result<_>>()
        .map(Some)
}
