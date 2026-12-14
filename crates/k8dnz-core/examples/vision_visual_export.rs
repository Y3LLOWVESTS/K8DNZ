use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::PathBuf;

use k8dnz_core::fixed::turn32::Turn32;
use k8dnz_core::signal::token::{Rgb, RgbPairToken};
use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::math::ClosedForm;
use k8dnz_core::vision::wave_b_field::WaveBField;
use k8dnz_core::vision::{color_at, wave_field, MotionEvent, Stage, TickRecord, VisionMachine};

const ANGLES: u32 = 64;
const HEIGHT_INTERVALS: u32 = 32;

#[derive(Clone, Copy)]
enum Field {
    Reference,
    A,
    B2,
    B7,
}

impl Field {
    const ALL: [Self; 4] = [Self::Reference, Self::A, Self::B2, Self::B7];

    fn name(self) -> &'static str {
        match self {
            Self::Reference => "reference",
            Self::A => "wave-a-v1",
            Self::B2 => "wave-b2-v1-beta2",
            Self::B7 => "wave-b2-v1-beta7",
        }
    }

    fn color(self, phase: Turn32, j: u32, n: u32, tick: u64, seed: u32) -> Rgb {
        match self {
            Self::Reference => color_at(phase, j, n, tick, seed),
            Self::A => wave_field::color_at(phase, j, n, tick, seed),
            Self::B2 => WaveBField::Modulated2.color_at(phase, j, n, tick, seed),
            Self::B7 => WaveBField::Modulated7.color_at(phase, j, n, tick, seed),
        }
        .expect("valid surface coordinate")
    }

    fn landing(self, record: &TickRecord, seed: u32) -> Option<RgbPairToken> {
        match self {
            Self::Reference => record.event.pair(),
            Self::A => wave_field::sample_landing(record, seed),
            Self::B2 => WaveBField::Modulated2.sample_landing(record, seed),
            Self::B7 => WaveBField::Modulated7.sample_landing(record, seed),
        }
    }
}

fn rgb_hex(rgb: Rgb) -> String {
    format!("{:02X}{:02X}{:02X}", rgb.r, rgb.g, rgb.b)
}

fn event_name(event: MotionEvent) -> &'static str {
    match event {
        MotionEvent::Initial => "initial",
        MotionEvent::Advance => "advance",
        MotionEvent::Transfer { .. } => "transfer",
        MotionEvent::Emit { .. } => "emit",
        MotionEvent::RimMiss => "rim_miss",
    }
}

fn writer(root: &PathBuf, name: &str) -> BufWriter<File> {
    BufWriter::new(File::create(root.join(name)).unwrap())
}

fn main() {
    let mut args = std::env::args_os().skip(1);

    let root = PathBuf::from(args.next().expect("output directory required"));

    assert!(args.next().is_none());

    fs::create_dir_all(&root).unwrap();

    let mut geometry = writer(&root, "geometry.csv");
    let mut frames = writer(&root, "frames.csv");
    let mut surface = writer(&root, "surface.csv");

    writeln!(
        geometry,
        "recipe,base_radius,top_radius,height,center_a,center_b,center_c"
    )
    .unwrap();

    writeln!(
        frames,
        "recipe,field,seed,tick,cycle,stage,event,a_turn32,c_turn32,climb_step,climb_total,incoming_a,incoming_c,surface_a,surface_c,emitted_a,emitted_c"
    ).unwrap();

    writeln!(
        surface,
        "recipe,field,seed,tick,phase_turn32,height_index,radius_num,height_num,denominator,r,g,b"
    )
    .unwrap();

    let mut motion_checks = 0u64;
    let mut frame_count = 0u64;
    let mut field_frames = 0u64;
    let mut surface_points = 0u64;
    let mut landing_checks = 0u64;

    for (recipe_id, recipe_name) in [
        (RecipeId::FixedV1, "fixed-v1"),
        (RecipeId::ShiftedV1, "shifted-v1"),
    ] {
        let recipe = recipe_id.recipe();
        let g = recipe.geometry();
        let centers = g.centers_x();

        let n = recipe.climb_steps();

        assert_eq!(n, 128);
        assert_eq!(n % HEIGHT_INTERVALS, 0);

        writeln!(
            geometry,
            "{},{},{},{},{},{},{}",
            recipe_name, g.base_radius, g.top_radius, g.height, centers[0], centers[1], centers[2],
        )
        .unwrap();

        for seed in [0u32, 0x1234_5678, 0x9234_d678] {
            let model = ClosedForm::new(recipe, seed).unwrap();

            let cycle = model.cycle_ticks().unwrap();
            let contact = cycle - u64::from(n);

            let ticks = if seed == 0 {
                vec![
                    0,
                    32,
                    96,
                    contact - 1,
                    contact,
                    contact + 32,
                    contact + 64,
                    contact + 96,
                    cycle - 1,
                    cycle,
                ]
            } else {
                vec![cycle * 128 - 1, cycle * 128, cycle * 129 - 1, cycle * 129]
            };

            assert!(ticks.windows(2).all(|w| w[0] < w[1]));

            let mut machine = VisionMachine::new(recipe, seed).unwrap();

            for tick in 1..=*ticks.last().unwrap() {
                let stepped = machine.step().unwrap();
                let direct = model.record_at(tick).unwrap();

                assert_eq!(stepped, direct, "motion mismatch at tick {tick}");

                motion_checks += 1;
            }

            for tick in ticks {
                let record = model.record_at(tick).unwrap();

                let stage = match record.stage {
                    Stage::Free => "free",
                    Stage::Climb => "climb",
                };

                if record.stage == Stage::Climb {
                    assert_eq!(record.c.0.wrapping_sub(record.a.0), Turn32::HALF.0,);
                }

                let step = record.climb_step.map(|j| j.to_string()).unwrap_or_default();

                let (incoming_a, incoming_c) = match record.event {
                    MotionEvent::Transfer {
                        incoming_a,
                        incoming_c,
                    } => (incoming_a.0.to_string(), incoming_c.0.to_string()),
                    _ => (String::new(), String::new()),
                };

                frame_count += 1;

                for field in Field::ALL {
                    let (surface_a, surface_c) = if let Some(j) = record.climb_step {
                        (
                            rgb_hex(field.color(record.a, j, n, tick, seed)),
                            rgb_hex(field.color(record.c, j, n, tick, seed)),
                        )
                    } else {
                        (String::new(), String::new())
                    };

                    let pair = field.landing(&record, seed);

                    assert_eq!(pair.is_some(), record.event.pair().is_some(),);

                    let (emitted_a, emitted_c) = if let Some(pair) = pair {
                        let a = rgb_hex(pair.a);
                        let c = rgb_hex(pair.c);

                        assert_eq!(a, surface_a);
                        assert_eq!(c, surface_c);

                        landing_checks += 1;

                        (a, c)
                    } else {
                        (String::new(), String::new())
                    };

                    writeln!(
                        frames,
                        "{},{},{:08X},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
                        recipe_name,
                        field.name(),
                        seed,
                        tick,
                        record.cycle,
                        stage,
                        event_name(record.event),
                        record.a.0,
                        record.c.0,
                        step,
                        n,
                        incoming_a,
                        incoming_c,
                        surface_a,
                        surface_c,
                        emitted_a,
                        emitted_c,
                    )
                    .unwrap();

                    field_frames += 1;

                    for h in 0..=HEIGHT_INTERVALS {
                        let j = h * n / HEIGHT_INTERVALS;

                        let section = g.section(j, n).unwrap();

                        for i in 0..ANGLES {
                            let phase =
                                Turn32((u64::from(i) * (1u64 << 32) / u64::from(ANGLES)) as u32);

                            let rgb = field.color(phase, j, n, tick, seed);

                            writeln!(
                                surface,
                                "{},{},{:08X},{},{},{},{},{},{},{},{},{}",
                                recipe_name,
                                field.name(),
                                seed,
                                tick,
                                phase.0,
                                j,
                                section.radius_num,
                                section.height_num,
                                section.denominator,
                                rgb.r,
                                rgb.g,
                                rgb.b,
                            )
                            .unwrap();

                            surface_points += 1;
                        }
                    }
                }
            }
        }
    }

    geometry.flush().unwrap();
    frames.flush().unwrap();
    surface.flush().unwrap();

    assert_eq!(frame_count, 36);
    assert_eq!(field_frames, 144);
    assert_eq!(surface_points, 304_128);
    assert_eq!(landing_checks, 40);

    println!("P4_MOTION_CHECKS={motion_checks}");
    println!("P4_FRAMES={frame_count}");
    println!("P4_FIELD_FRAMES={field_frames}");
    println!("P4_SURFACE_POINTS={surface_points}");
    println!("P4_LANDING_CHECKS={landing_checks}");
    println!("P4_INTEGER_EXPORT=PASS");
}
