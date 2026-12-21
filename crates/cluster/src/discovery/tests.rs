use super::*;
use crate::tests::{assign, harness, leader, online, returns};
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
fn renamed_instance_replaces_dns_key_without_republishing_same_endpoint() -> Result<()> {
    let mut leaders = BTreeMap::new();
    let endpoint = Leader {
        identity: "machine".into(),
        addr: SocketAddr::from((HOME.address, 3001)),
        version: VERSION,
    };
    let _ = remember(&mut leaders, "old", endpoint.clone())?;
    ensure!(
        !remember(&mut leaders, "new", endpoint.clone())?,
        "redundant topology update"
    );
    let _ = leaders.remove("old");
    ensure!(
        leaders.get("new") == Some(&endpoint),
        "late goodbye removed new instance"
    );
    Ok(())
}

async fn changed(browser: &mut Browser, updates: &crate::Announcements) -> Result<()> {
    loop {
        let event = browser.changes.recv_async().await?;
        if browser.observe(event)? {
            updates.send(browser.snapshot()).await?;
            drop(updates.reserve_many(updates.max_capacity()).await?);
            return Ok(());
        }
    }
}

#[tokio::test]
#[ignore = "requires IPv4 multicast loopback"]
async fn mdns_goodbye_does_not_revoke_live_grpc_lease() -> Result<()> {
    let lan = select(Some(Ipv4Addr::LOCALHOST))?;
    let service = format!("_cp-{:08x}._tcp.local.", Uuid::new_v4().as_fields().0);
    let (mut coordinator, address) = leader("coordinator").await?;
    let (mut worker, updates) = harness("worker", None);
    let mut browser = Browser::open(lan, "worker", None, &service).await?;
    let mut advert = Browser::create(lan, "coordinator", Some(address.addr.port()), &service)?;
    advert.register()?;
    let limit = Duration::from_secs(5);
    time::timeout(limit, changed(&mut browser, &updates)).await??;
    online(&mut coordinator, "worker").await?;
    online(&mut worker, "coordinator").await?;
    assign(&coordinator, &mut worker, 3).await?;
    let name = advert
        .registered
        .take()
        .context("missing DNS-SD instance")?;
    let _ = advert.daemon.0.unregister(&name)?;
    time::timeout(limit, changed(&mut browser, &updates)).await??;
    ensure!(browser.leaders.is_empty(), "missing mDNS goodbye");
    returns(&mut coordinator, worker).await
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
