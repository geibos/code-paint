use super::*;
use anyhow::ensure;
use mdns_sd::{InterfaceId, ScopedIpV4};

const HOME: Lan = Lan {
    address: Ipv4Addr::new(192, 168, 7, 3),
    mask: Ipv4Addr::new(255, 255, 255, 0),
    index: 4,
};

const ALTERNATE: Lan = Lan {
    address: Ipv4Addr::new(10, 0, 0, 1),
    index: 5,
    ..HOME
};

#[test]
fn auto_selection_never_guesses_between_networks() -> Result<()> {
    let available = [HOME, ALTERNATE];
    let message = choose(&available, None)
        .err()
        .context("chose randomly")?
        .to_string();
    ensure!(
        message.contains("192.168.7.3") && message.contains("10.0.0.1"),
        "missing choices"
    );
    ensure!(
        choose(&available, Some(HOME.address))?.index == 4,
        "wrong interface"
    );
    ensure!(
        choose(&available, Some(Ipv4Addr::UNSPECIFIED)).is_err(),
        "wildcard listen"
    );
    Ok(())
}

fn scoped(address: Ipv4Addr, index: u32) -> ScopedIp {
    ScopedIp::V4(ScopedIpV4::new(
        address,
        InterfaceId {
            name: "local".into(),
            index,
        },
    ))
}

#[test]
fn discovery_and_transport_stay_on_selected_subnet() {
    let neighbor = Ipv4Addr::new(192, 168, 7, 11);
    assert_eq!(
        HOME.scoped(&scoped(neighbor, 4)),
        Some(neighbor),
        "local neighbor"
    );
    assert!(
        HOME.scoped(&scoped(neighbor, 5)).is_none(),
        "discovery via another NIC"
    );
}

#[test]
fn restart_replaces_stale_dns_instance_without_conflict() -> Result<()> {
    let mut leaders = BTreeMap::new();
    let old = Leader {
        identity: "machine".into(),
        addr: SocketAddr::from((HOME.address, 3001)),
        version: 1,
    };
    let new = Leader {
        addr: SocketAddr::from((HOME.address, 3002)),
        ..old.clone()
    };
    let _ = remember(&mut leaders, "old", old)?;
    let _ = remember(&mut leaders, "new", new.clone())?;
    ensure!(
        leaders.len() == 1 && leaders.get("new") == Some(&new),
        "stale incarnation caused a split"
    );
    Ok(())
}

#[test]
fn rejects_unroutable_and_wrong_network_peers() {
    for host in [
        Ipv4Addr::new(192, 168, 8, 8),
        Ipv4Addr::new(192, 168, 7, 255),
        Ipv4Addr::new(198, 51, 100, 7),
        Ipv4Addr::LOCALHOST,
    ] {
        assert!(
            !HOME.contains(host.into()),
            "cross-network traffic to {host}"
        );
    }
}
