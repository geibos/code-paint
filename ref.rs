use argon2::{Algorithm, Argon2, Block, Params, Version};
use std::io::{Read, Write};
use std::process::{Command, Stdio};
use std::sync::{
    Barrier,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

const N: usize = 1024;

fn cpu() -> impl FnMut(u32) -> [u8; 32] {
    let params = Params::new(1024, 1, 1, Some(32)).expect("fixed parameters");
    let mut memory = vec![Block::new(); params.block_count()];
    let hasher = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    move |i| {
        let mut msg = [0; 15];
        msg[..4].copy_from_slice(&i.to_le_bytes());
        let mut out = [0; 32];
        hasher
            .hash_password_into_with_memory(&msg, &[0x5a; 16], &mut out, &mut memory)
            .expect("fixed sizes");
        out
    }
}

fn main() -> std::io::Result<()> {
    let mut child = Command::new("./gpu")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut send = child.stdin.take().expect("piped");
    let mut recv = child.stdout.take().expect("piped");
    let mut out = vec![0u8; N * 32];
    let mut sequence = 0x1234_0000_u32;
    let mut batch = |size: usize| -> std::io::Result<u32> {
        let base = sequence;
        sequence += size as u32;
        send.write_all(&[base.to_le_bytes(), (size as u32).to_le_bytes()].concat())?;
        recv.read_exact(&mut out[..size * 32])?;
        Ok(base)
    };
    let base = batch(N)?;
    let mut reference = cpu();
    for (i, data) in out.as_chunks::<32>().0.iter().enumerate() {
        assert_eq!(
            *data,
            reference(base + i as u32),
            "GPU mismatch at index {i}"
        );
    }
    println!("1024/1024 GPU results verified against RustCrypto");
    let mut run = |n: usize| -> std::io::Result<()> {
        send.write_all(&sequence.to_le_bytes())?;
        send.write_all(&(n as u32).to_le_bytes())?;
        recv.read_exact(&mut out[..n * 32])?;
        sequence += n as u32;
        Ok(())
    };
    for n in [128, 512, N] {
        run(n)?;
        let start = Instant::now();
        let mut count = 0;
        while start.elapsed() < Duration::from_millis(350) {
            run(n)?;
            count += n;
        }
        println!(
            "batch {n}: {:.1} H/s",
            count as f64 / start.elapsed().as_secs_f64()
        );
    }
    for workers in [0, 6, 8, 10] {
        let mut rates = [0.0; 3];
        for rate in &mut rates {
            let start_gate = Barrier::new(workers + 1);
            let stop = AtomicBool::new(false);
            std::thread::scope(|scope| -> std::io::Result<()> {
                let mut handles = Vec::new();
                for w in 0..workers {
                    let (gate, flag) = (&start_gate, &stop);
                    handles.push(scope.spawn(move || {
                        let mut hash = cpu();
                        let base = 0x8000_0000 + ((w as u32) << 24);
                        for i in 0..32 {
                            std::hint::black_box(hash(base + i));
                        }
                        gate.wait(); // Warm-up complete.
                        gate.wait(); // Timer started.
                        let mut count = 0;
                        while !flag.load(Ordering::Relaxed) {
                            std::hint::black_box(hash(base + 32 + count));
                            count += 1;
                        }
                        count
                    }));
                }
                start_gate.wait();
                let start = Instant::now();
                start_gate.wait();
                let mut gpu_count = 0;
                while start.elapsed() < Duration::from_millis(450) {
                    if let Err(e) = run(N) {
                        stop.store(true, Ordering::Relaxed);
                        return Err(e);
                    }
                    gpu_count += N;
                }
                stop.store(true, Ordering::Relaxed);
                let cpu_count: u32 = handles
                    .into_iter()
                    .map(|h| h.join().expect("CPU worker"))
                    .sum();
                let secs = start.elapsed().as_secs_f64();
                let g = gpu_count as f64 / secs;
                let c = f64::from(cpu_count) / secs;
                *rate = g + c;
                println!(
                    "CPU {workers}: {secs:.4}s GPU {g:.1} CPU {c:.1} combined {:.1}",
                    *rate
                );
                Ok(())
            })?;
        }
        rates.sort_by(f64::total_cmp);
        println!(
            "CPU {workers}: median {:.1} H/s | {:.2} px/s",
            rates[1],
            rates[1] / 256.0
        );
    }
    drop(send);
    assert!(child.wait()?.success());
    Ok(())
}
