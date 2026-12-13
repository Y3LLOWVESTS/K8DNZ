use std::io::{self, Write};
use std::process::ExitCode;
use std::str::FromStr;

use clap::Parser;

use k8dnz_core::signal::token::RgbPairToken;

use k8dnz_core::vision::{MotionEvent, Stage, TickRecord, VisionMachine, VisionRecipe};

#[derive(Parser, Debug)]
#[command(name = "vision")]
#[command(about = "Deterministic K8DNZ fixed-frustum simulator")]
struct Args {
    #[arg(
        long,
        default_value_t = 1,
        value_parser = positive_decimal
    )]
    pairs: u64,

    #[arg(
        long,
        default_value_t = 0,
        value_parser = decimal::<u32>
    )]
    seed: u32,

    #[arg(
        long,
        default_value_t = 65_536,
        value_parser = positive_decimal
    )]
    max_ticks: u64,

    #[arg(long)]
    trace: bool,

    #[arg(long)]
    raw: bool,
}

fn decimal<T: FromStr>(s: &str) -> Result<T, String> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err("expected an unsigned decimal integer".into());
    }

    s.parse::<T>().map_err(|_| "integer out of range".into())
}

fn positive_decimal(s: &str) -> Result<u64, String> {
    let value = decimal::<u64>(s)?;

    if value == 0 {
        return Err("value must be greater than zero".into());
    }

    Ok(value)
}

fn write_colors(out: &mut impl Write, pair: RgbPairToken) -> io::Result<()> {
    let [ar, ag, ab, cr, cg, cb] = pair.to_bytes();

    write!(
        out,
        "a={ar:02X}{ag:02X}{ab:02X} \
         c={cr:02X}{cg:02X}{cb:02X}"
    )
}

fn write_trace(out: &mut impl Write, s: TickRecord) -> io::Result<()> {
    let stage = match s.stage {
        Stage::Free => "free",
        Stage::Climb => "climb",
    };

    write!(
        out,
        "tick={} cycle={} stage={} a_raw={} c_raw={} \
         climb_step=",
        s.tick, s.cycle, stage, s.a.0, s.c.0
    )?;

    match s.climb_step {
        Some(j) => write!(out, "{j}")?,
        None => write!(out, "-")?,
    }

    write!(out, " total_climb_steps={}", s.total_climb_steps)?;

    match s.event {
        MotionEvent::Initial => {
            write!(out, " event=initial")?;
        }

        MotionEvent::Advance => {
            write!(out, " event=advance")?;
        }

        MotionEvent::Transfer {
            incoming_a,
            incoming_c,
        } => {
            write!(
                out,
                " event=transfer incoming_a_raw={} \
                 incoming_c_raw={}",
                incoming_a.0, incoming_c.0
            )?;
        }

        MotionEvent::Emit { pair } => {
            write!(out, " event=emit ")?;
            write_colors(out, pair)?;
        }

        MotionEvent::RimMiss => {
            write!(out, " event=rim_miss")?;
        }
    }

    writeln!(out)
}

fn run(args: &Args, out: &mut impl Write, err: &mut impl Write) -> io::Result<u8> {
    let recipe = VisionRecipe::fixed_v1();

    let mut machine = match VisionMachine::new(recipe, args.seed) {
        Ok(machine) => machine,

        Err(error) => {
            writeln!(err, "error={error}")?;
            err.flush()?;
            return Ok(2);
        }
    };

    let mut transfers = 0u64;

    let mut outcome = (3u8, "budget_exhausted");

    if args.trace {
        write_trace(err, machine.snapshot())?;
    }

    for _ in 0..args.max_ticks {
        let record = match machine.step() {
            Ok(record) => record,

            Err(error) => {
                writeln!(err, "error={error}")?;

                outcome = (1, "internal_error");
                break;
            }
        };

        if args.trace {
            write_trace(err, record)?;
        }

        match record.event {
            MotionEvent::Transfer { .. } => {
                transfers += 1;
            }

            MotionEvent::Emit { pair } => {
                if args.raw {
                    out.write_all(&pair.to_bytes())?;
                } else {
                    write!(out, "pair={} tick={} ", machine.emissions(), record.tick)?;

                    write_colors(out, pair)?;
                    writeln!(out)?;
                }

                if machine.emissions() == args.pairs {
                    outcome = (0, "complete");
                    break;
                }
            }

            MotionEvent::RimMiss => {
                outcome = (4, "rim_miss");
                break;
            }

            MotionEvent::Initial | MotionEvent::Advance => {}
        }
    }

    out.flush()?;

    writeln!(
        err,
        "model={} seed={} ticks={} transfers={} \
         emissions={} status={}",
        VisionRecipe::ID,
        args.seed,
        machine.snapshot().tick,
        transfers,
        machine.emissions(),
        outcome.1
    )?;

    err.flush()?;

    Ok(outcome.0)
}

fn main() -> ExitCode {
    let args = Args::parse();

    let stdout = io::stdout();
    let stderr = io::stderr();

    let mut out = stdout.lock();
    let mut err = stderr.lock();

    match run(&args, &mut out, &mut err) {
        Ok(code) => ExitCode::from(code),

        Err(error) => {
            let _ = writeln!(err, "io_error={error}");
            let _ = err.flush();

            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FailingWriter {
        fail_on_flush: bool,
    }

    impl Write for FailingWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if self.fail_on_flush {
                Ok(buf.len())
            } else {
                Err(io::Error::from(io::ErrorKind::BrokenPipe))
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            if self.fail_on_flush {
                Err(io::Error::from(io::ErrorKind::BrokenPipe))
            } else {
                Ok(())
            }
        }
    }

    #[test]
    fn write_failure_is_propagated() {
        let args = Args::parse_from(["vision", "--raw"]);

        let mut out = FailingWriter {
            fail_on_flush: false,
        };

        let mut err = Vec::new();

        let error = run(&args, &mut out, &mut err).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
    }

    #[test]
    fn flush_failure_is_propagated() {
        let args = Args::parse_from(["vision", "--raw"]);

        let mut out = FailingWriter {
            fail_on_flush: true,
        };

        let mut err = Vec::new();

        let error = run(&args, &mut out, &mut err).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
    }
}
