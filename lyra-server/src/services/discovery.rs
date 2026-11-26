// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Announces the server on the local network over mDNS (DNS-SD).

use std::{
    net::IpAddr,
    time::Duration,
};

use anyhow::Context;
use mdns_sd::{
    DaemonStatus,
    IfKind,
    IfPredicate,
    ServiceDaemon,
    ServiceInfo,
};
use tokio_util::sync::CancellationToken;

use crate::services::{
    STATE,
    settings::server::SERVER_NAME_MAX_BYTES,
};

const SERVICE_TYPE: &str = "_lyra._tcp.local.";
/// How long starting waits for the daemon to report its sockets.
const STATUS_WAIT: Duration = Duration::from_secs(1);
/// How long stopping waits for the daemon to send its goodbyes and exit.
const STOP_WAIT: Duration = Duration::from_secs(1);
/// How often a desired advert the daemon couldn't take is tried again.
const RETRY_INTERVAL: Duration = Duration::from_secs(60);
const TXT_ENTRY_MAX: usize = 255;
const _: () = assert!("name=".len() + SERVER_NAME_MAX_BYTES <= TXT_ENTRY_MAX);

/// Keeps the advert of the server listening on `port` in line with the `discovery.enabled`
/// setting until `shutdown`.
pub(crate) async fn run(port: u16, shutdown: CancellationToken) {
    run_on(port, None, shutdown).await;
}

/// With `loopback_port`, announces on loopback only, over that mDNS port.
async fn run_on(port: u16, loopback_port: Option<u16>, shutdown: CancellationToken) {
    let server_id = match lyra_db::server::get(&*STATE.db.read().await) {
        Ok(Some(server)) => server.id,
        Ok(None) => {
            tracing::warn!("local network discovery is off: the server has no id");
            return;
        }
        Err(err) => {
            tracing::warn!(error = %err, "local network discovery is off: the server id is unreadable");
            return;
        }
    };
    let mut settings_changed = STATE.watch_settings_changes();
    let mut announcer = Announcer::new(loopback_port);
    let mut url_omission_reported = false;
    loop {
        let desired = desired_advert(&server_id, port);
        if let Some(advert) = &desired
            && advert.omits_url
            && !url_omission_reported
        {
            tracing::warn!(
                "the published URL is too long for the local network advert, which leaves it out"
            );
            url_omission_reported = true;
        }
        let wanted = desired.is_some();
        announcer.apply(desired).await;
        let retry = wanted && !announcer.is_active();
        tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            Ok(()) = settings_changed.changed() => {}
            () = tokio::time::sleep(RETRY_INTERVAL), if retry => {}
        }
    }
    announcer.stop().await;
}

fn desired_advert(server_id: &str, port: u16) -> Option<Advert> {
    let config = STATE.config();
    config.discovery.enabled.then(|| {
        Advert::new(
            server_id,
            &config.server_name,
            port,
            STATE.boot.get().tls.is_some(),
            config.published_url.as_deref(),
        )
    })
}

/// The listener binds IPv4 only, so only IPv4 addresses are announced, and only on networks a
/// client could share with the server.
fn announces_on(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.is_private() || ip.is_link_local(),
        IpAddr::V6(_) => false,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Advert {
    instance: String,
    host: String,
    port: u16,
    properties: Vec<(&'static str, String)>,
    /// A published URL was set but doesn't fit a TXT entry.
    omits_url: bool,
}

impl Advert {
    fn new(
        server_id: &str,
        server_name: &str,
        port: u16,
        tls: bool,
        published_url: Option<&str>,
    ) -> Self {
        let mut properties = vec![
            ("id", server_id.to_string()),
            ("name", server_name.to_string()),
            ("tls", if tls { "1" } else { "0" }.to_string()),
        ];
        let url = published_url.filter(|url| "url=".len() + url.len() <= TXT_ENTRY_MAX);
        if let Some(url) = url {
            properties.push(("url", url.to_string()));
        }
        let instance = host_label(server_id);
        Self {
            host: format!("{instance}.local."),
            instance,
            port,
            properties,
            omits_url: published_url.is_some() && url.is_none(),
        }
    }

    fn service_info(&self) -> Result<ServiceInfo, mdns_sd::Error> {
        ServiceInfo::new(
            SERVICE_TYPE,
            &self.instance,
            &self.host,
            (),
            self.port,
            self.properties.as_slice(),
        )
        .map(ServiceInfo::enable_addr_auto)
    }
}

/// The instance and host label: `lyra-` and the first eight letters and digits of `server_id`,
/// lowercased, as the id's other characters don't belong in a host name.
fn host_label(server_id: &str) -> String {
    let suffix: String = server_id
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .take(8)
        .collect();
    if suffix.is_empty() {
        "lyra".to_string()
    } else {
        format!("lyra-{suffix}")
    }
}

struct Announcer {
    loopback_port: Option<u16>,
    active: Option<Active>,
    failure_reported: bool,
}

/// A running daemon with the advert it has registered.
struct Active {
    daemon: ServiceDaemon,
    advert: Advert,
}

impl Announcer {
    fn new(loopback_port: Option<u16>) -> Self {
        Self {
            loopback_port,
            active: None,
            failure_reported: false,
        }
    }

    fn is_active(&self) -> bool {
        self.active.is_some()
    }

    /// Every advert of a run has the same instance name, so registering a new one updates it in
    /// place. A failed update leaves the announcer stopped, so the retry starts it over.
    async fn apply(&mut self, desired: Option<Advert>) {
        let Some(advert) = desired else {
            self.stop().await;
            return;
        };
        if let Some(active) = &mut self.active {
            if active.advert != advert {
                match register(&active.daemon, &advert) {
                    Ok(()) => active.advert = advert,
                    Err(err) => {
                        self.report_failure(&err);
                        self.stop().await;
                    }
                }
            }
            return;
        }
        match start_and_register(self.loopback_port, &advert).await {
            Ok(daemon) => {
                tracing::info!(
                    instance = advert.instance,
                    port = advert.port,
                    "announcing the server on the local network"
                );
                self.failure_reported = false;
                self.active = Some(Active { daemon, advert });
            }
            Err(err) => self.report_failure(&err),
        }
    }

    fn report_failure(&mut self, err: &anyhow::Error) {
        if !self.failure_reported {
            tracing::warn!(
                error = %format!("{err:#}"),
                "local network discovery is unavailable; retrying"
            );
            self.failure_reported = true;
        }
    }

    /// Shuts the daemon down, which sends the goodbye for the advert.
    async fn stop(&mut self) {
        if let Some(active) = self.active.take() {
            shut_down(active.daemon).await;
            tracing::info!("stopped announcing the server on the local network");
        }
    }
}

fn register(daemon: &ServiceDaemon, advert: &Advert) -> anyhow::Result<()> {
    daemon
        .register(advert.service_info()?)
        .context("registering the advert")
}

/// A daemon announcing `advert`, or none at all.
async fn start_and_register(
    loopback_port: Option<u16>,
    advert: &Advert,
) -> anyhow::Result<ServiceDaemon> {
    let daemon = ServiceDaemon::new_with_port(loopback_port.unwrap_or(mdns_sd::MDNS_PORT))?;
    let interfaces = match loopback_port {
        Some(_) => IfKind::LoopbackV4,
        None => IfKind::Predicate(IfPredicate::new(|interface| announces_on(interface.ip()))),
    };
    let started = async {
        daemon.disable_interface(IfKind::All)?;
        daemon.enable_interface(interfaces)?;
        ipv4_socket_bound(&daemon).await?;
        register(&daemon, advert)
    };
    match started.await {
        Ok(()) => Ok(daemon),
        Err(err) => {
            shut_down(daemon).await;
            Err(err)
        }
    }
}

/// The daemon starts with either socket bound, and only the IPv4 one is used.
async fn ipv4_socket_bound(daemon: &ServiceDaemon) -> anyhow::Result<()> {
    let status = daemon.status()?;
    match tokio::time::timeout(STATUS_WAIT, status.recv_async()).await {
        Ok(Ok(DaemonStatus::Running(state))) => {
            let socket = state.ipv4_socket();
            anyhow::ensure!(
                socket.is_bound(),
                "no IPv4 mDNS socket: {}",
                socket.bind_error().unwrap_or("not bound")
            );
            Ok(())
        }
        _ => anyhow::bail!("the mDNS daemon did not report its sockets"),
    }
}

async fn shut_down(daemon: ServiceDaemon) {
    if let Ok(status) = daemon.shutdown() {
        let _ = tokio::time::timeout(STOP_WAIT, status.recv_async()).await;
    }
}

#[cfg(test)]
mod tests {
    use std::net::{
        Ipv4Addr,
        Ipv6Addr,
    };

    use mdns_sd::{
        ResolvedService,
        ServiceEvent,
    };

    use super::*;
    use crate::services::testing::{
        init_default_test_state,
        publish_config,
        runtime_test_lock,
    };

    const SERVER_ID: &str = "Ab_Cd-EfGhjklmnopqrst";

    fn properties(advert: &Advert) -> Vec<(&str, &str)> {
        advert
            .properties
            .iter()
            .map(|(key, value)| (*key, value.as_str()))
            .collect()
    }

    #[test]
    fn an_advert_names_the_instance_and_host_after_the_server_id() {
        let advert = Advert::new(SERVER_ID, "Living room 2.0", 4746, false, None);

        assert_eq!(advert.instance, "lyra-abcdefgh");
        assert_eq!(advert.host, "lyra-abcdefgh.local.");
        assert_eq!(advert.port, 4746);
        let info = advert.service_info().expect("the advert is valid");
        assert_eq!(info.get_fullname(), "lyra-abcdefgh._lyra._tcp.local.");
        assert!(info.is_addr_auto());
    }

    #[test]
    fn the_host_label_keeps_only_letters_and_digits_of_the_id() {
        assert_eq!(host_label("-_ab-CD_12-"), "lyra-abcd12");
        assert_eq!(host_label("-_-"), "lyra");
    }

    #[test]
    fn an_advert_carries_the_server_id_name_and_tls_without_a_published_url() {
        let plain = Advert::new(SERVER_ID, "media", 4746, false, None);
        let tls = Advert::new(SERVER_ID, "media", 4746, true, None);

        assert_eq!(
            properties(&plain),
            [("id", SERVER_ID), ("name", "media"), ("tls", "0")]
        );
        assert_eq!(
            properties(&tls),
            [("id", SERVER_ID), ("name", "media"), ("tls", "1")]
        );
        assert!(!plain.omits_url);
    }

    #[test]
    fn an_advert_carries_the_published_url_when_one_is_set() {
        let plain = Advert::new(
            SERVER_ID,
            "media",
            4746,
            false,
            Some("http://media.example"),
        );
        let tls = Advert::new(
            SERVER_ID,
            "media",
            4746,
            true,
            Some("https://media.example"),
        );

        assert_eq!(
            properties(&plain),
            [
                ("id", SERVER_ID),
                ("name", "media"),
                ("tls", "0"),
                ("url", "http://media.example")
            ]
        );
        assert_eq!(
            properties(&tls),
            [
                ("id", SERVER_ID),
                ("name", "media"),
                ("tls", "1"),
                ("url", "https://media.example")
            ]
        );
    }

    #[test]
    fn an_advert_leaves_out_a_published_url_too_long_for_a_txt_entry() {
        let longest = format!(
            "https://{}",
            "a".repeat(TXT_ENTRY_MAX - "url=https://".len())
        );
        let too_long = format!("{longest}a");

        let fits = Advert::new(SERVER_ID, "media", 4746, true, Some(&longest));
        let omitted = Advert::new(SERVER_ID, "media", 4746, true, Some(&too_long));

        assert!(!fits.omits_url);
        assert!(fits.service_info().is_ok());
        assert!(omitted.omits_url);
        assert_eq!(
            properties(&omitted),
            [("id", SERVER_ID), ("name", "media"), ("tls", "1")]
        );
    }

    #[test]
    fn only_private_and_link_local_ipv4_addresses_are_announced() {
        let announced = |ip: [u8; 4]| announces_on(IpAddr::V4(Ipv4Addr::from(ip)));

        assert!(announced([10, 1, 2, 3]));
        assert!(announced([172, 16, 0, 1]));
        assert!(announced([192, 168, 1, 20]));
        assert!(announced([169, 254, 3, 4]));
        assert!(!announced([172, 32, 0, 1]));
        assert!(!announced([127, 0, 0, 1]));
        assert!(!announced([100, 64, 0, 1]));
        assert!(!announced([8, 8, 8, 8]));
        assert!(!announces_on(IpAddr::V6(Ipv6Addr::new(
            0xfe80, 0, 0, 0, 0, 0, 0, 1
        ))));
    }

    fn unused_udp_port() -> u16 {
        std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))
            .and_then(|socket| socket.local_addr())
            .expect("an unused port")
            .port()
    }

    fn loopback_browser(
        port: u16,
    ) -> anyhow::Result<(ServiceDaemon, mdns_sd::Receiver<ServiceEvent>)> {
        let browser = ServiceDaemon::new_with_port(port)?;
        browser.disable_interface(IfKind::All)?;
        browser.enable_interface(IfKind::LoopbackV4)?;
        let events = browser.browse(SERVICE_TYPE)?;
        Ok((browser, events))
    }

    /// The next browse event `matches` picks, within a watchdog.
    async fn next_event<T>(
        events: &mdns_sd::Receiver<ServiceEvent>,
        mut matches: impl FnMut(ServiceEvent) -> Option<T>,
    ) -> T {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let event = events.recv_async().await.expect("the browse is running");
                if let Some(found) = matches(event) {
                    return found;
                }
            }
        })
        .await
        .expect("the event arrives")
    }

    fn resolved(event: ServiceEvent, server_id: &str) -> Option<Box<ResolvedService>> {
        match event {
            ServiceEvent::ServiceResolved(service)
                if service.get_property_val_str("id") == Some(server_id) =>
            {
                Some(service)
            }
            _ => None,
        }
    }

    fn removed(event: ServiceEvent, fullname: &str) -> Option<()> {
        match event {
            ServiceEvent::ServiceRemoved(_, removed) if removed == fullname => Some(()),
            _ => None,
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_advert_follows_the_settings_until_shutdown() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let server_id = lyra_db::server::ensure(&mut *STATE.db.write().await)?.id;
        let mdns_port = unused_udp_port();
        let shutdown = CancellationToken::new();
        let announcer = tokio::spawn(run_on(4746, Some(mdns_port), shutdown.clone()));
        let (browser, events) = loopback_browser(mdns_port)?;

        let service = next_event(&events, |event| resolved(event, &server_id)).await;
        assert_eq!(service.get_property_val_str("tls"), Some("0"));
        assert_eq!(service.get_property_val_str("url"), None);
        assert_eq!(service.get_port(), 4746);
        assert!(service.get_addresses_v4().contains(&Ipv4Addr::LOCALHOST));
        let fullname = service.get_fullname().to_string();

        let mut config = (*STATE.config()).clone();
        config.published_url = Some("https://media.example".to_string());
        publish_config(config.clone());
        next_event(&events, |event| {
            resolved(event, &server_id).filter(|service| {
                service.get_property_val_str("url") == Some("https://media.example")
            })
        })
        .await;

        // A browser that cached the first TXT still takes it for current when it comes back, so a
        // fresh one checks the reverted advert.
        config.published_url = None;
        publish_config(config.clone());
        let (fresh_browser, fresh_events) = loopback_browser(mdns_port)?;
        next_event(&fresh_events, |event| {
            resolved(event, &server_id)
                .filter(|service| service.get_property_val_str("url").is_none())
        })
        .await;
        let _ = fresh_browser.shutdown();

        config.discovery.enabled = false;
        publish_config(config.clone());
        next_event(&events, |event| removed(event, &fullname)).await;

        config.discovery.enabled = true;
        publish_config(config);
        next_event(&events, |event| resolved(event, &server_id)).await;

        shutdown.cancel();
        next_event(&events, |event| removed(event, &fullname)).await;
        tokio::time::timeout(STOP_WAIT + Duration::from_secs(1), announcer).await??;
        let _ = browser.shutdown();
        Ok(())
    }

    /// Waits until the browse resolves the advert of `server_id` with TXT `name`, each version
    /// of it under `fullname` and none withdrawn on the way.
    async fn named(
        events: &mdns_sd::Receiver<ServiceEvent>,
        server_id: &str,
        fullname: &str,
        name: &str,
    ) {
        next_event(events, |event| {
            if let ServiceEvent::ServiceRemoved(_, removed) = &event {
                panic!("{removed} was withdrawn");
            }
            let service = resolved(event, server_id)?;
            assert_eq!(service.get_fullname(), fullname);
            (service.get_property_val_str("name") == Some(name)).then_some(())
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_renamed_server_keeps_its_instance_name_and_updates_its_txt_name()
    -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let server_id = lyra_db::server::ensure(&mut *STATE.db.write().await)?.id;
        let fullname = format!("{}.{SERVICE_TYPE}", host_label(&server_id));
        let mdns_port = unused_udp_port();
        let shutdown = CancellationToken::new();
        let announcer = tokio::spawn(run_on(4746, Some(mdns_port), shutdown.clone()));
        let (browser, events) = loopback_browser(mdns_port)?;
        let mut config = (*STATE.config()).clone();
        named(&events, &server_id, &fullname, &config.server_name).await;
        for name in ["Living room 2.0", "Den", "DEN"] {
            config.server_name = name.to_string();
            publish_config(config.clone());
            named(&events, &server_id, &fullname, name).await;
        }

        shutdown.cancel();
        next_event(&events, |event| removed(event, &fullname)).await;
        tokio::time::timeout(STOP_WAIT + Duration::from_secs(1), announcer).await??;
        let _ = browser.shutdown();
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_second_server_under_the_same_instance_name_takes_a_suffixed_one()
    -> anyhow::Result<()> {
        let mdns_port = unused_udp_port();
        let (browser, events) = loopback_browser(mdns_port)?;
        let mut first = Announcer::new(Some(mdns_port));
        let mut second = Announcer::new(Some(mdns_port));

        first
            .apply(Some(Advert::new("abcdefgh-1", "Den", 4746, false, None)))
            .await;
        let announced = next_event(&events, |event| resolved(event, "abcdefgh-1")).await;
        second
            .apply(Some(Advert::new("abcdefgh-2", "Den", 4747, false, None)))
            .await;
        let renamed = next_event(&events, |event| resolved(event, "abcdefgh-2")).await;

        assert_eq!(announced.get_fullname(), "lyra-abcdefgh._lyra._tcp.local.");
        assert_eq!(
            renamed.get_fullname(),
            "lyra-abcdefgh (2)._lyra._tcp.local."
        );
        assert_eq!(renamed.get_port(), 4747);
        first.stop().await;
        second.stop().await;
        let _ = browser.shutdown();
        Ok(())
    }
}
