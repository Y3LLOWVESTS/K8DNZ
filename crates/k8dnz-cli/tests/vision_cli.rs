use std::process::{Command, Output};

const EXPECTED: [u8; 96] = [
    0x00, 0xA0, 0xFF, 0xFF, 0x5F, 0x00, 0xFF, 0x00, 0xC0, 0x00, 0xFF, 0x3F, 0xE0, 0xFF, 0x00, 0x1F,
    0x00, 0xFF, 0x00, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0xDF, 0x00, 0xFF, 0x20, 0xFF, 0x00, 0xFF, 0xBF,
    0x00, 0x00, 0x40, 0xFF, 0x00, 0xFF, 0x9F, 0xFF, 0x00, 0x60, 0x7F, 0x00, 0xFF, 0x80, 0xFF, 0x00,
    0xFF, 0x5F, 0x00, 0x00, 0xA0, 0xFF, 0x00, 0xFF, 0x3F, 0xFF, 0x00, 0xC0, 0x1F, 0x00, 0xFF, 0xE0,
    0xFF, 0x00, 0xFF, 0x00, 0x00, 0x00, 0xFF, 0xFF, 0x20, 0xFF, 0x00, 0xDF, 0x00, 0xFF, 0x00, 0x40,
    0xFF, 0xFF, 0xBF, 0x00, 0xFF, 0x00, 0x60, 0x00, 0xFF, 0x9F, 0x80, 0xFF, 0x00, 0x7F, 0x00, 0xFF,
];

fn run(args: &[&str]) -> Output {
    let dir = tempfile::tempdir().unwrap();

    Command::new(env!("CARGO_BIN_EXE_vision"))
        .args(args)
        .current_dir(dir.path())
        .output()
        .expect("failed to execute vision")
}

#[test]
fn default_run_emits_one_pair() {
    let out = run(&[]);

    assert_eq!(out.status.code(), Some(0));

    assert_eq!(
        out.stdout.as_slice(),
        b"pair=1 tick=256 a=00A0FF c=FF5F00\n"
    );

    assert_eq!(
        out.stderr.as_slice(),
        b"model=fixed-v1 seed=0 ticks=256 transfers=1 \
          emissions=1 status=complete\n"
    );
}

#[test]
fn raw_stream_matches_all_reference_bytes() {
    let out = run(&["--pairs", "16", "--seed", "0", "--raw"]);

    assert_eq!(out.status.code(), Some(0));
    assert_eq!(out.stdout.len(), 96);

    assert_eq!(out.stdout.as_slice(), &EXPECTED[..]);

    assert_eq!(
        out.stderr.as_slice(),
        b"model=fixed-v1 seed=0 ticks=4096 transfers=16 \
          emissions=16 status=complete\n"
    );
}

#[test]
fn seed_changes_colors_without_changing_timing() {
    let out = run(&["--seed", "2147483648", "--raw"]);

    assert_eq!(out.status.code(), Some(0));

    assert_eq!(out.stdout.as_slice(), &[0xFF, 0x5F, 0x00, 0x00, 0xA0, 0xFF]);

    assert_eq!(
        out.stderr.as_slice(),
        b"model=fixed-v1 seed=2147483648 ticks=256 \
          transfers=1 emissions=1 status=complete\n"
    );

    let max_seed = run(&["--seed", "4294967295", "--raw"]);

    assert_eq!(max_seed.status.code(), Some(0));

    assert_eq!(max_seed.stdout.as_slice(), &EXPECTED[..6]);
}

#[test]
fn exact_tick_budget_succeeds() {
    let out = run(&["--pairs", "2", "--max-ticks", "512", "--raw"]);

    assert_eq!(out.status.code(), Some(0));

    assert_eq!(out.stdout.as_slice(), &EXPECTED[..12]);

    assert_eq!(
        out.stderr.as_slice(),
        b"model=fixed-v1 seed=0 ticks=512 transfers=2 \
          emissions=2 status=complete\n"
    );
}

#[test]
fn short_tick_budget_produces_no_pair() {
    let out = run(&["--pairs", "1", "--max-ticks", "255", "--raw"]);

    assert_eq!(out.status.code(), Some(3));
    assert!(out.stdout.is_empty());

    assert_eq!(
        out.stderr.as_slice(),
        b"model=fixed-v1 seed=0 ticks=255 transfers=1 \
          emissions=0 status=budget_exhausted\n"
    );
}

#[test]
fn incomplete_multi_pair_run_preserves_prior_emission() {
    let out = run(&["--pairs", "2", "--max-ticks", "511", "--raw"]);

    assert_eq!(out.status.code(), Some(3));

    assert_eq!(out.stdout.as_slice(), &EXPECTED[..6]);

    assert_eq!(
        out.stderr.as_slice(),
        b"model=fixed-v1 seed=0 ticks=511 transfers=2 \
          emissions=1 status=budget_exhausted\n"
    );
}

#[test]
fn trace_is_complete_and_does_not_change_raw_bytes() {
    let normal = run(&["--pairs", "16", "--raw"]);

    let traced = run(&["--pairs", "16", "--raw", "--trace"]);

    assert_eq!(normal.status.code(), Some(0));
    assert_eq!(traced.status.code(), Some(0));

    assert_eq!(normal.stdout, traced.stdout);

    assert_eq!(traced.stdout.as_slice(), &EXPECTED[..]);

    let stderr = String::from_utf8(traced.stderr).unwrap();

    let lines: Vec<&str> = stderr.lines().collect();

    assert_eq!(lines.len(), 4098);

    assert_eq!(
        lines[0],
        "tick=0 cycle=1 stage=free \
         a_raw=2147483648 c_raw=0 \
         climb_step=- total_climb_steps=128 \
         event=initial"
    );

    assert_eq!(
        lines[128],
        "tick=128 cycle=1 stage=climb \
         a_raw=2147483648 c_raw=0 \
         climb_step=0 total_climb_steps=128 \
         event=transfer incoming_a_raw=0 \
         incoming_c_raw=2147483648"
    );

    assert_eq!(
        lines[256],
        "tick=256 cycle=1 stage=climb \
         a_raw=0 c_raw=2147483648 \
         climb_step=128 total_climb_steps=128 \
         event=emit a=00A0FF c=FF5F00"
    );

    assert_eq!(
        lines[257],
        "tick=257 cycle=2 stage=free \
         a_raw=2231369728 c_raw=4177526784 \
         climb_step=- total_climb_steps=128 \
         event=advance"
    );

    assert_eq!(
        lines
            .iter()
            .filter(|line| line.contains("event=transfer"))
            .count(),
        16
    );

    assert_eq!(
        lines
            .iter()
            .filter(|line| line.contains("event=emit"))
            .count(),
        16
    );

    for (tick, line) in lines[..4097].iter().enumerate() {
        assert!(
            line.starts_with(&format!("tick={tick} ")),
            "missing or unexpected tick: {line}"
        );
    }

    assert_eq!(
        lines[4097],
        "model=fixed-v1 seed=0 ticks=4096 transfers=16 \
         emissions=16 status=complete"
    );
}

#[test]
fn invalid_arguments_are_rejected_without_output() {
    for (flag, value) in [
        ("--pairs", "0"),
        ("--pairs", "+1"),
        ("--pairs", "-1"),
        ("--pairs", "18446744073709551616"),
        ("--max-ticks", "0"),
        ("--max-ticks", "abc"),
        ("--seed", "4294967296"),
        ("--seed", "-1"),
        ("--seed", "0xFF"),
    ] {
        let out = run(&["--raw", flag, value]);

        assert_eq!(out.status.code(), Some(2), "{flag} {value}");

        assert!(out.stdout.is_empty(), "{flag} {value}");

        assert!(!out.stderr.is_empty());
    }
}

#[test]
fn help_describes_available_arguments() {
    let out = run(&["--help"]);

    assert_eq!(out.status.code(), Some(0));

    let text = String::from_utf8(out.stdout).unwrap();

    for flag in ["--pairs", "--seed", "--max-ticks", "--trace", "--raw"] {
        assert!(text.contains(flag));
    }
}
