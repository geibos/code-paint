use crate::{Event, Events, MAX_PEERS, Shared, Signal, VERSION, wire};
use anyhow::{Context as _, Result, bail, ensure};
use if_addrs::{IfAddr, get_if_addrs};
use mdns_sd::{
    DaemonEvent, IfKind, Receiver, ResolvedService, ScopedIp, ServiceDaemon, ServiceEvent,
    ServiceInfo,
};
use std::sync::Arc;
use std::{
    collections::BTreeMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};
use tokio::{
    sync::mpsc,
    time::{self, Instant},
};
use uuid::Uuid;

#[cfg(test)]
mod tests;

pub(crate) const SERVICE: &str = "_code-paint._tcp.local.";
const PROBE: Duration = Duration::from_millis(1200);

#[derive(Clone, Copy)]
pub(crate) struct Lan {
    pub address: Ipv4Addr,
    pub mask: Ipv4Addr,
    pub index: u32,
}

impl Lan {
    pub(crate) fn contains(self, remote: IpAddr) -> bool {
        let IpAddr::V4(host) = remote else {
            return false;
        };
        if self.address.is_loopback() {
            return host.is_loopback();
        }
        let network = self.address & self.mask;
        (host.is_private() || host.is_link_local())
            && (host & self.mask) == network
            && host != network
            && host != (network | !self.mask)
    }

    fn scoped(self, address: &ScopedIp) -> Option<Ipv4Addr> {
        let ScopedIp::V4(host) = address else {
            return None;
        };
        let local = host
            .interface_ids()
            .iter()
            .any(|nic| nic.index == self.index);
        (local && self.contains((*host.addr()).into())).then_some(*host.addr())
    }
}

fn networks() -> Result<Vec<Lan>> {
    let mut choices = Vec::new();
    for nic in get_if_addrs()? {
        if !nic.is_oper_up() || nic.is_p2p() {
            continue;
        }
        if let (IfAddr::V4(addr), Some(index)) = (nic.addr, nic.index)
            && (addr.ip.is_private() || addr.ip.is_link_local() || addr.ip == Ipv4Addr::LOCALHOST)
            && (1..=30).contains(&addr.prefixlen)
        {
            choices.push(Lan {
                address: addr.ip,
                mask: addr.netmask,
                index,
            });
        }
    }
    choices.sort_unstable_by_key(|lan| lan.address);
    Ok(choices)
}

/// List usable private/link-local IPv4 addresses, excluding loopback.
///
/// # Errors
/// Returns the OS error when interface enumeration fails.
pub fn interfaces() -> Result<Vec<Ipv4Addr>> {
    Ok(networks()?
        .into_iter()
        .map(|nic| nic.address)
        .filter(|host| !host.is_loopback())
        .collect())
}

pub(crate) fn select(address: Option<Ipv4Addr>) -> Result<Lan> {
    choose(&networks()?, address)
}

fn choose(available: &[Lan], address: Option<Ipv4Addr>) -> Result<Lan> {
    let mut choices = available.iter().filter(|lan| {
        address.map_or_else(|| !lan.address.is_loopback(), |host| host == lan.address)
    });
    match (choices.next(), choices.next()) {
        (Some(lan), None) => Ok(*lan),
        (None, _) if address.is_none() => choose(available, Some(Ipv4Addr::LOCALHOST)),
        _ => {
            let options = available
                .iter()
                .map(|lan| lan.address.to_string())
                .collect::<Vec<_>>()
                .join(", ");
            bail!("No unique LAN interface; use --interface with one of: {options}")
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Leader {
    pub identity: String,
    pub addr: SocketAddr,
    pub version: u32,
}

fn resolve(lan: Lan, own: &str, service: &ResolvedService) -> Option<Leader> {
    let identity = service.get_property_val_str("id")?;
    if identity == own
        || !wire::valid_id(identity)
        || service.get_property_val_str("role")? != "coordinator"
        || service.get_port() == 0
    {
        return None;
    }
    let address = service
        .get_addresses()
        .iter()
        .find_map(|host| lan.scoped(host))?;
    Some(Leader {
        identity: identity.into(),
        addr: SocketAddr::from((address, service.get_port())),
        version: service
            .get_property_val_str("version")
            .and_then(|number| number.parse().ok())
            .unwrap_or_default(),
    })
}

struct Daemon(ServiceDaemon);
impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.shutdown();
    }
}

pub(crate) struct Browser {
    daemon: Daemon,
    changes: Receiver<ServiceEvent>,
    monitor: Receiver<DaemonEvent>,
    lan: Lan,
    own: String,
    pending: Option<ServiceInfo>,
    registered: Option<String>,
    leaders: BTreeMap<String, Leader>,
    saw_neighbor: bool,
    coordinator: bool,
    fence: Option<Arc<Shared>>,
}

impl Drop for Browser {
    fn drop(&mut self) {
        if let Some(name) = &self.registered {
            let _ = self.daemon.0.unregister(name);
        }
    }
}

fn advertisement(
    lan: Lan,
    identity: &str,
    port: Option<u16>,
    service: &str,
) -> Result<ServiceInfo> {
    let instance = Uuid::new_v4().simple().to_string();
    let role = port.map_or("worker", |_| "coordinator");
    let version = VERSION.to_string();
    let properties = [
        ("role", role),
        ("id", identity),
        ("version", version.as_str()),
    ];
    let mut record = ServiceInfo::new(
        service,
        &instance,
        &format!("{instance}.local."),
        IpAddr::V4(lan.address),
        port.unwrap_or_default(),
        properties.as_slice(),
    )?;
    record.set_interfaces(vec![IfKind::Addr(lan.address.into())]);
    record.set_host_ttl(10)?;
    record.set_other_ttl(10)?;
    Ok(record)
}

fn remember(leaders: &mut BTreeMap<String, Leader>, name: &str, leader: Leader) -> Result<bool> {
    if leaders.get(name) == Some(&leader) {
        return Ok(false);
    }
    // A crash leaves the previous DNS-SD instance cached until its TTL expires.
    // A newer announcement for this persistent node replaces that instance.
    let unchanged = !leaders.contains_key(name) && leaders.values().any(|peer| peer == &leader);
    leaders.retain(|_, peer| peer.identity != leader.identity);
    ensure!(
        leaders.len() < MAX_PEERS || leaders.contains_key(name),
        "too many coordinators"
    );
    let _ = leaders.insert(name.into(), leader);
    Ok(!unchanged)
}

impl Browser {
    fn create(lan: Lan, identity: &str, port: Option<u16>, service: &str) -> Result<Self> {
        let daemon = Daemon(ServiceDaemon::new()?);
        daemon.0.disable_interface(IfKind::All)?;
        let interface = IfKind::Addr(lan.address.into());
        daemon.0.enable_interface(interface)?;
        let monitor = daemon.0.monitor()?;
        let changes = daemon.0.browse(service)?;
        let pending = Some(advertisement(lan, identity, port, service)?);
        Ok(Self {
            daemon,
            changes,
            monitor,
            lan,
            own: identity.into(),
            pending,
            registered: None,
            leaders: BTreeMap::new(),
            saw_neighbor: false,
            coordinator: port.is_some(),
            fence: None,
        })
    }

    // A late coordinator must not advertise itself or disturb an existing run.
    async fn probe(&mut self) -> Result<()> {
        let started = Instant::now();
        while let Some(remaining) = PROBE.checked_sub(started.elapsed()) {
            let Ok(event) = time::timeout(remaining, self.changes.recv_async()).await else {
                break;
            };
            if self.observe(event?)? {
                break;
            }
        }
        Ok(())
    }

    pub(crate) async fn open(
        lan: Lan,
        identity: &str,
        port: Option<u16>,
        service: &str,
    ) -> Result<Self> {
        let mut browser = Self::create(lan, identity, port, service)?;
        if port.is_some() {
            browser.probe().await?;
        }
        if browser.leaders.is_empty() {
            browser.register()?;
        }
        Ok(browser)
    }

    pub(crate) fn initial(&self, updates: &mpsc::Sender<Vec<Leader>>) -> Result<()> {
        if !self.leaders.is_empty() {
            updates.try_send(self.snapshot())?;
        }
        Ok(())
    }

    pub(crate) fn attach(&mut self, shared: Arc<Shared>) {
        if self.coordinator {
            self.fence = Some(shared);
        }
    }

    fn block_if_split(&self) {
        if !self.leaders.is_empty()
            && let Some(shared) = &self.fence
        {
            shared.signal(Signal::Detected);
        }
    }

    fn register(&mut self) -> Result<()> {
        if let Some(record) = self.pending.take() {
            let name = record.get_fullname().to_owned();
            self.daemon.0.register(record)?;
            self.registered = Some(name);
        }
        Ok(())
    }

    fn snapshot(&self) -> Vec<Leader> {
        self.leaders.values().cloned().collect()
    }

    fn record(&mut self, service: &ResolvedService) -> Result<bool> {
        self.saw_neighbor |= service
            .get_property_val_str("id")
            .is_some_and(|identity| identity != self.own);
        let name = service.get_fullname();
        let Some(leader) = resolve(self.lan, &self.own, service) else {
            return Ok(self.leaders.remove(name).is_some());
        };
        remember(&mut self.leaders, name, leader)
    }

    fn observe(&mut self, event: ServiceEvent) -> Result<bool> {
        if let ServiceEvent::ServiceResolved(service) = event {
            return self.record(&service);
        }
        if let ServiceEvent::ServiceRemoved(_, name) = event {
            return Ok(self.leaders.remove(&name).is_some());
        }
        Ok(false)
    }

    async fn change(
        &mut self,
        event: ServiceEvent,
        updates: &mpsc::Sender<Vec<Leader>>,
        events: &Events,
    ) -> Result<()> {
        if self.observe(event)? {
            self.block_if_split();
            if self.leaders.is_empty() {
                self.register()?;
            }
            if self.leaders.values().any(|peer| peer.version != VERSION) {
                let _ = events.try_send(Event::Notice(
                    "Incompatible coordinator protocol version".into(),
                ));
            }
            updates.send(self.snapshot()).await?;
        }
        Ok(())
    }

    pub(crate) async fn run(mut self, updates: mpsc::Sender<Vec<Leader>>, events: Events) {
        if let Err(error) = self.listen(&updates, &events).await {
            let _ = events
                .send(Event::Notice(format!("mDNS stopped: {error}")))
                .await;
        }
    }

    fn check_neighbors(&self, events: &Events) {
        if !self.saw_neighbor {
            let _ = events.try_send(Event::Notice(format!(
                "No LAN peers on {}; if unexpected, check mDNS multicast",
                self.lan.address
            )));
        }
    }

    async fn listen(&mut self, updates: &mpsc::Sender<Vec<Leader>>, events: &Events) -> Result<()> {
        let check = time::sleep(Duration::from_secs(5));
        tokio::pin!(check);
        let mut checked = false;
        loop {
            tokio::select! {
                change=self.changes.recv_async()=> self.change(change.context("browser disconnected")?,updates,events).await?,
                event=self.monitor.recv_async()=>{
                    if let DaemonEvent::Error(error)=event? {
                        let _=events.try_send(Event::Notice(format!("mDNS error: {error}")));
                    }
                }
                ()=&mut check,if !checked=>{
                    checked=true;
                    self.check_neighbors(events);
                }
            }
        }
    }
}
