use anyhow::{Result, ensure};
use model::{HttpMode, Performance};

use super::{Key, Operator, check_rows, coordinator};

fn measured() -> Operator {
    let mut user = coordinator();
    user.snapshot.performance = Performance {
        seconds: 35.5,
        prices: (1..=23)
            .map(|bits| (bits, u64::from(bits).saturating_mul(10)))
            .collect(),
        mean_hashes: Some(127.25),
        mean_kib_hashes: Some(65_152.0),
        expected_ps: Some(2.0),
        confirmed_ps: Some(1.25),
        net_ps: Some(-0.5),
        efficiency: Some(-0.25),
    };
    let transport = &mut user.snapshot.transport;
    transport.pricing.protocol = Some(HttpMode::Http2);
    transport.publish.protocol = Some(HttpMode::Http1);
    transport.config.protocol = Some(HttpMode::Http2);
    user
}

#[test]
fn dashboard_distinguishes_price_adjusted_rates_from_capacity_and_mixed_http() -> Result<()> {
    let mut user = measured();
    user.snapshot.estimated_ps = 7.5;
    for width in [78, 120, 160] {
        let text = user.screen(width, 24)?.text;
        check_rows(
            &text,
            &[
                "Expected 2.00 Confirmed 1.25 px/s",
                "Net -0.50/s Eff -0.25",
                "Capacity 7.50 px/s",
                "HTTP auto → mixed",
            ],
        )?;
    }
    user.snapshot.performance.net_ps = Some(3.5);
    user.snapshot.performance.efficiency = Some(1.75);
    check_rows(&user.screen(78, 24)?.text, &["Net +3.50/s Eff +1.75"])
}

#[test]
fn compute_pages_reach_every_price_after_resize_and_wrap_in_reverse() -> Result<()> {
    for (width, height) in [(50, 15), (80, 24), (160, 46)] {
        let mut user = measured();
        ensure!(user.key('2').is_none() && user.key('z').is_none());
        let first = user.screen(width, height)?.text;
        let means = ["Mean hashes/px 127.25", "Mean KiB·hashes/px 65152.00"];
        check_rows(&first, &means)?;
        check_rows(&first, &["35.50s", "1 bits 10", "Net -0.50/s Eff -0.25"])?;
        ensure!(user.press(Key::Up).is_none());
        check_rows(&user.screen(width, height)?.text, &["23 bits 230"])?;
        check_rows(&user.screen(50, 15)?.text, &["23 bits 230"])?;
        ensure!(user.press(Key::PageDown).is_none());
        ensure!(user.screen(width, height)?.text == first);
        let text = pages(&mut user, width, height)?;
        for bits in 1_u64..=23 {
            let bucket = format!("{bits} bits {}", bits.saturating_mul(10));
            check_rows(&text, &[&bucket])?;
        }
    }
    Ok(())
}

fn pages(user: &mut Operator, width: u16, height: u16) -> Result<String> {
    let first = user.screen(width, height)?.text;
    let mut text = first.clone();
    for _ in 0..24 {
        ensure!(user.press(Key::Down).is_none());
        let screen = user.screen(width, height)?.text;
        if screen == first {
            return Ok(text);
        }
        text.push_str(&screen);
    }
    anyhow::bail!("pages did not wrap: {text}")
}

fn failing_operations() -> Operator {
    let mut user = measured();
    let transport = &mut user.snapshot.transport;
    transport.requested = HttpMode::Http2;
    transport.pricing.failures = [("timeout".into(), 12), ("connect".into(), 4)].into();
    transport.publish.failures = [("timeout".into(), 8), ("decode".into(), 2)].into();
    transport.config.failures = [("body".into(), 1)].into();
    transport.board.failures = [("connect".into(), 27)].into();
    user
}

#[test]
fn network_keeps_each_failure_with_its_operation_and_last_response() -> Result<()> {
    for (width, height) in [(50, 15), (80, 24), (160, 46)] {
        let mut user = failing_operations();
        ensure!(user.key('4').is_none() && user.key('z').is_none());
        let text = pages(&mut user, width, height)?;
        let observed = ["HTTP requested 2", "GET price HTTP/2", "POST HTTP/1.1"];
        check_rows(&text, &observed)?;
        check_rows(
            &text,
            &["GET config HTTP/2", "GET RGB --", "GET RGB connect 27"],
        )?;
        let failures = [
            "GET price timeout 12",
            "GET price connect 4",
            "POST timeout 8",
        ];
        check_rows(&text, &failures)?;
        check_rows(&text, &["POST decode 2", "GET config body 1"])?;
    }
    Ok(())
}

#[test]
fn measured_zero_is_not_an_unknown_rate_or_an_inferred_response() -> Result<()> {
    let mut user = coordinator();
    user.snapshot.performance.confirmed_ps = Some(0.0);
    user.snapshot.transport.requested = HttpMode::Http1;
    ensure!(user.key('2').is_none() && user.key('z').is_none());
    let text = user.screen(50, 15)?.text;
    let rates = [
        "Expected -- Confirmed 0.00",
        "Net --/s Eff --",
        "Mean hashes/px --",
    ];
    check_rows(&text, &rates)?;
    ensure!(user.key('4').is_none() && user.press(Key::Up).is_none());
    let network = user.screen(50, 15)?.text;
    check_rows(&network, &["HTTP requested 1.1", "GET price --", "POST --"])
}
