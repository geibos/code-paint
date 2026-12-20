use argon2::{Algorithm, Argon2, Block, Params, Version};
use std::hint::black_box;
use std::sync::{Barrier, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

const WINDOW: Duration = Duration::from_millis(450);

fn sample(workers: u16, round: u8) -> (f64, u64, u64, f64) {
    let ready = Barrier::new(usize::from(workers) + 1);
    let start = OnceLock::<Instant>::new();
    thread::scope(|scope| {
        let mut handles = Vec::new();
        for x in 0..workers {
            let (ready, start) = (&ready, &start);
            handles.push(scope.spawn(move || {
                let params = Params::new(1024, 1, 1, Some(32)).expect("fixed Canvas parameters");
                let mut memory = vec![Block::new(); params.block_count()];
                let argon = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
                let mut input = [0_u8; 15];
                input[..2].copy_from_slice(&x.to_le_bytes());
                input[4..7].copy_from_slice(&[17, 34, 51]);
                let salt = [round; 16];
                let mut hash = |data: &[u8]| {
                    let mut out = [0; 32];
                    argon
                        .hash_password_into_with_memory(data, &salt, &mut out, &mut memory)
                        .expect("fixed sizes");
                    black_box(out)
                };
                for _ in 0..32 {
                    hash(&input);
                }
                ready.wait();
                let clock = start.wait();
                let mut attempts = 0_u64;
                let mut pixels = 0_u16;
                while clock.elapsed() < WINDOW {
                    input[7..].copy_from_slice(&attempts.to_le_bytes());
                    if hash(&input)[0] == 0 {
                        pixels += 1;
                        input[2..4].copy_from_slice(&pixels.to_le_bytes());
                    }
                    attempts += 1;
                }
                (attempts, u64::from(pixels), clock.elapsed())
            }));
        }
        ready.wait();
        start.set(Instant::now()).expect("single start");
        let (mut hashes, mut hits, mut elapsed) = (0, 0, Duration::ZERO);
        for handle in handles {
            let (n, p, time) = handle.join().expect("worker failed");
            hashes += n;
            hits += p;
            elapsed = elapsed.max(time);
        }
        let secs = elapsed.as_secs_f64();
        (hashes as f64 / secs, hashes, hits, secs)
    })
}

fn main() {
    let mut samples = [[0.0; 3]; 11];
    for (round, order) in [
        [1, 2, 4, 6, 8, 10],
        [10, 8, 6, 4, 2, 1],
        [4, 8, 2, 10, 1, 6],
    ]
    .into_iter()
    .enumerate()
    {
        for workers in order {
            let (rate, hashes, hits, secs) = sample(workers, round as u8 + 1);
            samples[usize::from(workers)][round] = rate;
            println!("{workers} workers: {hashes} hashes, {hits} pixels in {secs:.4}s");
        }
    }
    for workers in [1, 2, 4, 6, 8, 10] {
        let mut rates = samples[workers];
        rates.sort_by(f64::total_cmp);
        let pps = rates[1] / 256.0;
        println!(
            "{workers}: {rates:.1?} H/s, {pps:.2} px/s, 64x64 {:.1}s, 128x128 {:.1}s, 256x256 {:.1}s",
            4096.0 / pps,
            16384.0 / pps,
            65536.0 / pps
        );
    }
}
