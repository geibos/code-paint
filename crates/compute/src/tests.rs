use crate::{
    Progress,
    calibrate::{calibrate, compare},
    cpu, execute,
    gpu::dispatch,
    limits::Limits,
    sample::{self, Rates},
    search::run,
    verify,
};
use anyhow::{Result, bail, ensure};
use model::{Challenge, Outcome, Pixel, Profile, Work};
use std::{
    io::sink,
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

const START: u64 = 0xfe01_0000_1122_3344;
const WORK: Work = Work {
    generation: 31,
    id: 49,
    pixel: Pixel {
        x: 0x0123,
        y: 0x0456,
        rgb: [0x31, 0x7f, 0xad],
    },
    challenge: Challenge {
        epoch: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
        bits: 7,
        kib: 64,
    },
    start: START,
    attempts: 16,
};
const SECOND: Work = Work {
    id: 44,
    generation: 3,
    attempts: 3,
    challenge: Challenge {
        epoch: [
            16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
        ],
        kib: 128,
        bits: 2,
    },
    ..WORK
};
const HIT: Outcome = Outcome {
    id: 49,
    generation: 31,
    hashes: 4,
    nonce: Some(START + 3),
};

fn cpu_profile(threads: usize) -> Profile {
    Profile {
        threads,
        ..Profile::default()
    }
}

fn accelerated(threads: usize) -> Profile {
    Profile {
        gpu: true,
        ..cpu_profile(threads)
    }
}

const fn difficulty(bits: u8) -> Work {
    Work {
        challenge: Challenge {
            bits,
            ..WORK.challenge
        },
        ..WORK
    }
}

const fn exhaustion(hashes: u32) -> Outcome {
    Outcome {
        generation: 31,
        id: 49,
        hashes,
        nonce: None,
    }
}

#[test]
fn matches_independent_argon2id_vector() -> Result<()> {
    // Node 26.7 crypto.argon2Sync('argon2id', memory=64, passes=parallelism=1,
    // tagLength=32) on hex 23015604317fad47332211000001fe with salt 010203...0f10.
    let expected = [
        0x01, 0x85, 0x64, 0x1a, 0x1c, 0xfe, 0x98, 0xd0, 0xcd, 0xb5, 0x5b, 0x5d, 0x28, 0xa8, 0x62,
        0x43, 0xc7, 0x83, 0x6a, 0xeb, 0x80, 0x45, 0xd7, 0x61, 0x7b, 0x46, 0xbf, 0x98, 0x34, 0xc9,
        0x94, 0x7a,
    ];
    let input = cpu::message(WORK.pixel, START + 3);
    ensure!(
        cpu::hash_batch(&WORK.challenge, &[input])? == [expected],
        "wrong Canvas digest"
    );
    Ok(())
}

#[test]
fn verification_binds_cost_and_bit_boundary() {
    assert!(verify(&WORK, START + 3), "exactly seven high zero bits");
    assert!(!verify(&WORK, START + 1), "only three high zero bits");
    assert!(!verify(&difficulty(8), START + 3), "not byte-aligned");
    let mut altered = WORK;
    altered.challenge.kib = 1_024;
    assert!(!verify(&altered, START + 3), "different memory cost");
    altered.challenge = SECOND.challenge;
    assert!(!verify(&altered, START + 3), "different challenge");
}

#[test]
fn rejects_valid_digest_outside_assignment() {
    let outside = Work {
        attempts: 3,
        ..WORK
    };
    let above = Work {
        start: START + 4,
        ..WORK
    };
    assert!(!verify(&outside, START + 3), "upper bound is exclusive");
    assert!(!verify(&above, START + 3), "before assignment");
}

#[test]
fn checks_bits_across_a_full_word() {
    let mut digest = [0; 32];
    digest[4] = 0x20;
    assert!(cpu::matches(&digest, 34), "exactly 34 leading zeroes");
    digest[4] = 0x40;
    assert!(!cpu::matches(&digest, 34), "only 33 leading zeroes");
}

#[test]
fn rejects_invalid_costs_and_attempts_before_hashing() {
    for kib in [0, 32, 96, 0x0001_0001, u32::MAX] {
        let bad = Challenge {
            kib,
            ..WORK.challenge
        };
        assert!(
            cpu::hash_batch(&bad, &[[0; 15]]).is_err(),
            "invalid cost {kib}"
        );
    }
    for bits in [0, 35, u8::MAX] {
        assert!(!verify(&difficulty(bits), START + 3), "invalid bits {bits}");
    }
    for attempts in [0, 4_097, u32::MAX] {
        let bad = Work { attempts, ..WORK };
        assert!(!verify(&bad, START + 3), "attempts={attempts}");
    }
}

const EARLY: Outcome = Outcome {
    id: 44,
    generation: 3,
    hashes: 1,
    nonce: Some(START),
};
const SHORT: Work = Work {
    id: 55,
    attempts: 3,
    ..WORK
};

#[test]
fn executes_mixed_costs_and_exhaustion_in_input_order() -> Result<()> {
    let batch = [WORK, SECOND, SHORT];
    let progress = Progress::default();
    let report = execute(&cpu_profile(1), &batch, &AtomicBool::new(false), &progress)?;
    ensure!(progress.counts() == (8, 0, 576), "mixed-cost accounting");
    let miss = Outcome {
        id: 55,
        ..exhaustion(3)
    };
    ensure!(
        report.outcomes == [HIT, EARLY, miss],
        "wrong per-assignment results"
    );
    ensure!(
        (report.cpu_hashes, report.gpu_hashes) == (8, 0),
        "CPU accounting"
    );
    Ok(())
}

#[test]
fn timed_cpu_pass_keeps_verifiable_outputs_and_excludes_device_time() -> Result<()> {
    let progress = Progress::timed();
    let report = execute(&cpu_profile(1), &[WORK], &AtomicBool::new(false), &progress)?;
    ensure!(report.outcomes == [HIT], "timing changed the search result");
    let Some(sample) = progress.timings() else {
        bail!("missing CPU sample");
    };
    ensure!(
        sample.gpu_calls == 0 && sample.gpu_host.is_zero() && sample.gpu_wait.is_zero(),
        "CPU-only work was attributed to the accelerator"
    );
    Ok(())
}

fn rejected(batch: &[Work]) -> bool {
    execute(
        &cpu_profile(1),
        batch,
        &AtomicBool::new(false),
        &Progress::default(),
    )
    .is_err()
}

#[test]
fn rejects_ranges_duplicate_ids_and_oversized_batches() {
    for attempts in [0, 4_097] {
        assert!(rejected(&[Work { attempts, ..WORK }]), "invalid attempts");
    }
    let overflow = Work {
        start: u64::MAX,
        attempts: 2,
        ..WORK
    };
    assert!(rejected(&[overflow]), "range wraps around");
    assert!(rejected(&[WORK, WORK]), "duplicate work id");
    let many: Vec<_> = (0..65).map(|key| Work { id: key, ..WORK }).collect();
    assert!(rejected(&many), "too many work items");
}

#[test]
fn rejects_invalid_parallelism() {
    for threads in [0, 257] {
        let profile = cpu_profile(threads);
        let probe = execute(
            &profile,
            &[WORK],
            &AtomicBool::new(false),
            &Progress::default(),
        );
        assert!(probe.is_err(), "invalid parallelism");
        assert!(
            calibrate(Some(threads), false).is_err(),
            "invalid user override"
        );
    }
}

#[test]
fn cancellation_never_claims_uncomputed_hashes() -> Result<()> {
    let mut costly = difficulty(34);
    costly.challenge.kib = 0x0001_0000;
    costly.attempts = 4_096;
    let report = execute(
        &accelerated(256),
        &[costly],
        &AtomicBool::new(true),
        &Progress::default(),
    )?;
    ensure!(
        (report.cpu_hashes, report.gpu_hashes) == (0, 0),
        "cancelled attempts"
    );
    ensure!(report.outcomes == [exhaustion(0)], "no partial work");
    Ok(())
}

#[test]
fn parallel_cpu_covers_last_nonce_without_wraparound() -> Result<()> {
    let last = Work {
        start: u64::MAX - 6,
        attempts: 7,
        ..difficulty(34)
    };
    let report = execute(
        &cpu_profile(4),
        &[last],
        &AtomicBool::new(false),
        &Progress::default(),
    )?;
    ensure!(report.outcomes == [exhaustion(7)], "last nonce skipped");
    ensure!(
        (report.cpu_hashes, report.gpu_hashes) == (7, 0),
        "worker accounting"
    );
    Ok(())
}

#[test]
fn incorrect_full_gpu_digest_replays_reserved_range_on_cpu() -> Result<()> {
    let cancel = AtomicBool::new(false);
    let progress = Progress::default();
    let device = |challenge: &Challenge, inputs: &[[u8; 15]]| {
        let mut digests = cpu::hash_batch(challenge, inputs)?;
        // Keep the first seven bits intact: checking difficulty alone would pass.
        digests[3][31] ^= 1;
        Ok(digests)
    };
    let report = run(&accelerated(0), &[WORK], (&cancel, &progress), device)?;
    ensure!(
        report.warning.is_some(),
        "GPU mismatch must reach the operator"
    );
    ensure!(
        (report.cpu_hashes, report.gpu_hashes) == (4, 0),
        "fallback counts"
    );
    ensure!(report.outcomes == [HIT], "untrusted GPU output used");
    ensure!(progress.counts() == (4, 0, 256), "discarded GPU submission");
    Ok(())
}

#[test]
fn failed_gpu_preserves_previous_dispatch_and_replays_the_rest() -> Result<()> {
    let cancel = AtomicBool::new(false);
    let profile = accelerated(0);
    let progress = Progress::default();
    let device = |challenge: &Challenge, inputs: &[[u8; 15]]| {
        if challenge == &WORK.challenge {
            ensure!(progress.counts() == (0, 3, 384), "missing live GPU credit");
            bail!("lost device");
        }
        cpu::hash_batch(challenge, inputs)
    };
    let report = run(&profile, &[SECOND, WORK], (&cancel, &progress), device)?;
    ensure!(progress.counts() == (4, 3, 640), "fallback counted twice");
    let warning = report.warning.unwrap_or_default();
    ensure!(warning.contains("lost device"), "lost GPU diagnostic");
    ensure!(
        (report.cpu_hashes, report.gpu_hashes) == (4, 3),
        "fallback counts"
    );
    ensure!(report.outcomes.last() == Some(&HIT), "lost failed batch");
    Ok(())
}

#[test]
fn hybrid_replays_only_failed_work_with_a_single_cpu_lane() -> Result<()> {
    let cancel = AtomicBool::new(false);
    let report = run(
        &accelerated(1),
        &[difficulty(34)],
        (&cancel, &Progress::default()),
        |_, _| bail!("lost device"),
    )?;
    ensure!(report.warning.is_some(), "failure must be visible");
    ensure!(
        report.outcomes == [exhaustion(16)],
        "nonces lost or duplicated"
    );
    ensure!(
        (report.cpu_hashes, report.gpu_hashes) == (16, 0),
        "false GPU credit"
    );
    Ok(())
}

#[test]
fn mixed_execution_accounts_for_disjoint_attempts_on_both_devices() -> Result<()> {
    let cancel = AtomicBool::new(false);
    let report = run(
        &accelerated(2),
        &[difficulty(34)],
        (&cancel, &Progress::default()),
        cpu::hash_batch,
    )?;
    ensure!(report.warning.is_none(), "valid reference device");
    ensure!(
        report.cpu_hashes > 0 && report.gpu_hashes > 0,
        "both lanes must work"
    );
    ensure!(
        report.cpu_hashes + report.gpu_hashes == 16,
        "duplicate attempts"
    );
    ensure!(report.outcomes == [exhaustion(16)], "incomplete batch");
    Ok(())
}

#[test]
fn cpu_progress_is_visible_while_the_device_still_owns_its_half() -> Result<()> {
    let cancel = AtomicBool::new(false);
    let progress = Progress::default();
    let device = |challenge: &Challenge, inputs: &[[u8; 15]]| {
        let start = Instant::now();
        while progress.counts().0 < 8 {
            ensure!(start.elapsed() < Duration::from_secs(5), "CPU not visible");
            thread::yield_now();
        }
        ensure!(progress.counts() == (8, 0, 512), "premature GPU credit");
        cpu::hash_batch(challenge, inputs)
    };
    let control = (&cancel, &progress);
    let report = run(&accelerated(1), &[difficulty(34)], control, device)?;
    ensure!(report.warning.is_none(), "CPU stalled behind the device");
    ensure!(progress.counts() == (8, 8, 1_024), "incomplete mixed work");
    Ok(())
}

#[test]
fn counts_only_the_submitted_prefix_when_cancelled_mid_batch() -> Result<()> {
    let cancel = AtomicBool::new(false);
    let task = difficulty(34);
    let progress = Progress::default();
    let device = |challenge: &Challenge, inputs: &[[u8; 15]]| {
        let (sent, _) = inputs.split_at(2);
        let hashes = cpu::hash_batch(challenge, sent)?;
        cancel.store(true, Ordering::Release);
        Ok(hashes)
    };
    let report = run(&accelerated(0), &[task], (&cancel, &progress), device)?;
    ensure!(report.warning.is_none(), "misreported cancellation");
    ensure!(report.gpu_hashes == 2, "physical submission count");
    ensure!(progress.counts() == (0, 2, 128), "unsent suffix excluded");
    ensure!(
        report.outcomes == [exhaustion(2)],
        "unsubmitted hashes counted"
    );
    Ok(())
}

#[test]
#[ignore = "requires hardware compute"]
fn full_native_batch_matches_every_rustcrypto_byte() -> Result<()> {
    let inputs: Vec<_> = (0..1_024)
        .map(|nonce| cpu::message(WORK.pixel, nonce))
        .collect();
    let expected = cpu::hash_batch(&WORK.challenge, &inputs)?;
    let actual = dispatch(&WORK.challenge, &inputs)?;
    ensure!(
        actual == expected,
        "complete 1024-input device batch mismatch"
    );
    Ok(())
}

#[test]
fn stops_between_batches_and_accounts_only_completed_inputs() -> Result<()> {
    let cancel = AtomicBool::new(false);
    let profile = accelerated(0);
    let progress = Progress::default();
    let device = |challenge: &Challenge, inputs: &[[u8; 15]]| {
        let computed = cpu::hash_batch(challenge, inputs)?;
        cancel.store(true, Ordering::Release);
        Ok(computed)
    };
    let report = run(&profile, &[WORK, SECOND], (&cancel, &progress), device)?;
    let skipped = Outcome {
        generation: 3,
        id: 44,
        ..exhaustion(0)
    };
    ensure!(
        (report.cpu_hashes, report.gpu_hashes) == (0, 16),
        "wrong partial counts"
    );
    ensure!(report.outcomes.last() == Some(&skipped), "did not stop");
    Ok(())
}

#[test]
fn memory_budget_limits_active_lanes_without_reducing_cost() -> Result<()> {
    let cost = 0x0001_0000;
    ensure!(
        Limits::new(64, cost, 0xFFFF).is_err(),
        "must afford one hash"
    );
    let limits = Limits::new(64, cost, 0x0002_0000)?;
    ensure!(
        limits.threads == 2 && limits.batch(cost) == 2,
        "worker memory limit"
    );
    ensure!(limits.batch(64) == 1_024, "driver input limit");
    Ok(())
}

#[test]
fn cpu_only_calibration_measures_only_requested_worker_count() -> Result<()> {
    let profile = calibrate(Some(1), false)?;
    ensure!(!profile.gpu && profile.threads == 1, "CPU thread cap");
    ensure!(
        !profile
            .fingerprint
            .starts_with(concat!("compute-", env!("CARGO_PKG_VERSION"), "-v1/")),
        "old single-device calibration is still reusable"
    );
    ensure!(
        profile.gpu_hps == 0.0 && profile.cpu_hps.is_finite() && profile.cpu_hps > 0.0,
        "CPU rates"
    );
    ensure!(
        profile.warning.is_none(),
        "explicit CPU mode is not a device error"
    );
    Ok(())
}

#[test]
#[ignore = "requires a hardware compute device"]
fn native_calibration_respects_caps_and_identifies_the_measured_device() -> Result<()> {
    let selected = calibrate(Some(2), true)?;
    ensure!(selected.warning.is_none(), "GPU should pass calibration");
    ensure!(
        selected.fingerprint == crate::fingerprint(),
        "profile reuse"
    );
    ensure!(
        selected.gpu && (1..=2).contains(&selected.threads),
        "hybrid CPU cap"
    );
    for rate in [selected.cpu_hps, selected.gpu_hps] {
        ensure!(rate.is_finite() && rate > 0.0, "missing throughput");
    }
    let cancel = AtomicBool::new(false);
    let report = execute(&selected, &[difficulty(34)], &cancel, &Progress::default())?;
    ensure!(
        report.cpu_hashes > 0 && report.gpu_hashes > 0 && report.outcomes == [exhaustion(16)],
        "calibrated profile did not share real work"
    );
    Ok(())
}

fn synthetic(threads: usize, batch: usize, cpu_only: f64, gpu_only: f64) -> Result<Rates> {
    let (cpu, gpu) = match (threads, batch) {
        (_, 0) => (cpu_only, 0.0),
        (0, _) => (0.0, gpu_only),
        (1, _) => (100.0, 550.0),
        (2, _) => (200.0, 410.0),
        _ => bail!("CPU limit exceeded"),
    };
    Ok(Rates { threads, cpu, gpu })
}

#[test]
fn only_mixed_rates_compete_but_benchmark_prints_both_baselines() -> Result<()> {
    let limits = Limits::new(2, sample::COST, 8 * sample::COST)?;
    for (cpu_only, gpu_only) in [(900.0, 800.0), (800.0, 900.0)] {
        let mut output = Vec::new();
        let rates = |threads, batch| synthetic(threads, batch, cpu_only, gpu_only);
        let selected = compare(limits, Some(|| Ok("GPU".to_owned())), &mut output, rates)?;
        ensure!(selected.gpu && selected.threads == 1, "wrong hybrid winner");
        ensure!(
            (selected.cpu_hps, selected.gpu_hps) == (100.0, 550.0),
            "rates must come from the same trial"
        );
        let text = String::from_utf8(output)?;
        for rate in [cpu_only, gpu_only] {
            ensure!(text.contains(&format!("{rate:.1} H/s")), "missing baseline");
        }
    }
    Ok(())
}

#[test]
fn incomplete_mixed_sample_cannot_win_by_reporting_one_device() -> Result<()> {
    let limits = Limits::new(2, sample::COST, 8 * sample::COST)?;
    for (cpu, gpu) in [(0.0, 900.0), (900.0, 0.0)] {
        let rates = |threads, batch| {
            if threads == 1 && batch > 0 {
                return Ok(Rates { threads, cpu, gpu });
            }
            synthetic(threads, batch, 100.0, 500.0)
        };
        let selected = compare(limits, Some(|| Ok("GPU".to_owned())), &mut sink(), rates)?;
        ensure!(selected.gpu && selected.threads == 2, "incomplete trial");
    }
    Ok(())
}

#[test]
fn failure_during_mixed_sampling_restores_measured_cpu_profile() -> Result<()> {
    let limits = Limits::new(1, sample::COST, sample::COST)?;
    let rates = |threads, batch| {
        ensure!(threads == 0 || batch == 0, "device lost");
        synthetic(threads, batch, 100.0, 500.0)
    };
    let selected = compare(limits, Some(|| Ok("GPU".to_owned())), &mut sink(), rates)?;
    ensure!(!selected.gpu && selected.threads == 1, "CPU fallback");
    ensure!(
        (selected.cpu_hps, selected.gpu_hps) == (100.0, 0.0),
        "fallback rates"
    );
    ensure!(
        selected
            .warning
            .is_some_and(|note| note.contains("device lost")),
        "GPU warning"
    );
    Ok(())
}

#[test]
fn device_failure_is_visible_and_safe_to_send_over_lan() -> Result<()> {
    let broken = || bail!("EGL initialization:\n{}", "причина".repeat(600));
    let limits = Limits::new(1, sample::COST, sample::COST)?;
    let profile = compare(limits, Some(broken), &mut sink(), sample::measure)?;
    ensure!(profile.cpu_hps > 0.0 && !profile.gpu, "no CPU fallback");
    let note = profile.warning.unwrap_or_default();
    ensure!(
        note.contains("EGL initialization"),
        "missing driver failure"
    );
    ensure!(
        note.len() <= 2_048 && !note.chars().any(char::is_control),
        "invalid LAN profile"
    );
    Ok(())
}

#[test]
#[ignore = "requires a hardware compute device"]
fn native_backend_executes_a_combined_assignment() -> Result<()> {
    let profile = accelerated(1);
    let report = execute(
        &profile,
        &[difficulty(34)],
        &AtomicBool::new(false),
        &Progress::default(),
    )?;
    ensure!(
        report.warning.is_none(),
        "{}",
        report.warning.unwrap_or_default()
    );
    ensure!(
        report.cpu_hashes > 0 && report.gpu_hashes > 0,
        "both lanes must work"
    );
    ensure!(report.outcomes == [exhaustion(16)], "mixed dispatch counts");
    Ok(())
}
