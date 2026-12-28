use anyhow::Result;
use pnet_packet::{Packet, ip::IpNextHeaderProtocols, ipv4::Ipv4Packet};
use serde::{Deserialize, Serialize};
use std::{fmt::Debug, net::Ipv4Addr};
use tracing::debug;
use tun_rs::{AsyncDevice, DeviceBuilder, Layer};

use actor_helper::{Action, Handle, act};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Ipv4Pkg(Vec<u8>);

impl<'a> From<Ipv4Packet<'a>> for Ipv4Pkg {
    fn from(value: Ipv4Packet<'a>) -> Self {
        Ipv4Pkg(value.packet().to_vec())
    }
}

impl Ipv4Pkg {
    // Accept anything that can be viewed as a byte slice.
    pub fn new<B: AsRef<[u8]>>(buf: B) -> Result<Self> {
        let v = buf.as_ref().to_vec();
        let pkg = Ipv4Pkg(v);
        // validate
        pkg.to_ipv4_packet()?;
        Ok(pkg)
    }

    // Borrowing view over the internal bytes.
    pub fn to_ipv4_packet(&self) -> Result<Ipv4Packet<'_>> {
        Ipv4Packet::new(&self.0).ok_or_else(|| anyhow::anyhow!("Invalid IPv4 packet"))
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.0
    }
}

#[derive(Debug, Clone)]
pub struct Tun {
    api: Handle<TunActor, anyhow::Error>,
}

struct TunActor {
    ip: Ipv4Addr,
    dev: AsyncDevice,
    rx: actor_helper::Receiver<Action<TunActor>>,
    to_remote_writer: tokio::sync::broadcast::Sender<Ipv4Pkg>,
    _keep_alive_to_remote_writer: tokio::sync::broadcast::Receiver<Ipv4Pkg>,
    closing: bool,
}

// Adapters of several networks may come up at the same time. Creating them one
// by one avoids loading a half written wintun.dll.
static CREATE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

impl Debug for TunActor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TunActor")
            .field("ip", &self.ip)
            .field("dev", &"AsyncDevice")
            .finish()
    }
}

impl Tun {
    pub async fn new(
        ip: Ipv4Addr,
        network_id: &str,
        to_remote_writer: tokio::sync::broadcast::Sender<Ipv4Pkg>,
    ) -> Result<Self> {
        let _create_guard = CREATE_LOCK.lock().await;

        #[cfg(target_os = "windows")]
        dll_export().await?;

        let builder = DeviceBuilder::new()
            .ipv4(ip, 24, None)
            .layer(Layer::L3)
            .mtu(1280);

        // One adapter per network with a stable name. Linux limits interface
        // names to 15 characters, macOS only allows utunN (chosen by the OS).
        #[cfg(any(target_os = "windows", target_os = "linux"))]
        let builder = builder.name(format!("iroh-{}", &network_id[..network_id.len().min(8)]));
        #[cfg(not(any(target_os = "windows", target_os = "linux")))]
        let _ = network_id;

        // A stable guid lets windows remember the adapter (firewall profile)
        // instead of registering a new network on every connect.
        #[cfg(target_os = "windows")]
        let builder = {
            use sha2::Digest;
            let hash = sha2::Sha256::digest(format!("iroh-lan-adapter-{network_id}"));
            let mut guid = [0u8; 16];
            guid.copy_from_slice(&hash[..16]);
            builder.device_guid(u128::from_le_bytes(guid))
        };

        let dev = builder.build_async()?;

        let (api, rx) = Handle::channel();

        tokio::spawn(async move {
            let mut actor = TunActor {
                ip,
                to_remote_writer: to_remote_writer.clone(),
                dev,
                rx,
                _keep_alive_to_remote_writer: to_remote_writer.subscribe(),
                closing: false,
            };
            let _ = actor.run().await;
        });

        Ok(Self { api })
    }

    pub async fn write(&self, pkg: Ipv4Pkg) -> Result<()> {
        self.api.call(act!(actor => actor.write_to_tun(pkg))).await
    }

    pub async fn subscribe(&self) -> Result<tokio::sync::broadcast::Receiver<Ipv4Pkg>> {
        self.api.call(act!(actor => actor.subscribe())).await
    }

    pub async fn close(&self) -> Result<()> {
        self.api
            .call(act!(actor =>
                actor.close()
            ))
            .await
    }
}

impl TunActor {
    async fn run(&mut self) -> Result<()> {
        let mut dev_buf = [0u8; 1024 * 128];
        loop {
            tokio::select! {

                // Handle API actions
                action = self.rx.recv_async() => {
                    // all handles dropped or closed: dropping the device removes the adapter
                    let Ok(action) = action else { break };
                    action(self).await;
                    if self.closing {
                        break;
                    }
                }
                Ok(len) = self.dev.recv(&mut dev_buf) => {
                    if let Ok(ip_pkg) = Ipv4Pkg::new(&dev_buf[..len]) {
                        let ip_pkg = ip_pkg.to_ipv4_packet().expect("this should have been validated during 'Ipv4Pkg::new' creation");
                        if matches!(
                            ip_pkg.get_next_level_protocol(),
                            IpNextHeaderProtocols::Tcp | IpNextHeaderProtocols::Udp | IpNextHeaderProtocols::Icmp
                        ) {
                            // if packet is ment for local ip: write
                            // if ment for ip of remote node: vpn -> write

                            debug!(
                                "{} {} {}",
                                ip_pkg.get_next_level_protocol(),
                                ip_pkg.get_source(),
                                ip_pkg.get_destination(),
                            );

                            if ip_pkg.get_destination() == self.ip {
                                debug!("injected in local tun");
                                let _ = self.dev.send(ip_pkg.packet()).await;
                            } else {
                                let _res = self.to_remote_writer.send(ip_pkg.into());

                               debug!("forwarding_to_remote_writer {}", _res.is_ok());
                            }

                        }
                    }
                }
                _ = tokio::signal::ctrl_c() => {
                    break
                }
            }
        }
        Ok(())
    }

    // validated write
    pub async fn write_to_tun(&self, pkg: Ipv4Pkg) -> Result<()> {
        let data = pkg.to_ipv4_packet()?.packet().to_vec();
        let _l = self.dev.send(&data).await?;
        debug!("tun_send-size: {} {}", data.len(), _l);
        Ok(())
    }

    pub async fn subscribe(&mut self) -> Result<tokio::sync::broadcast::Receiver<Ipv4Pkg>> {
        Ok(self.to_remote_writer.subscribe())
    }

    pub async fn close(&mut self) -> Result<()> {
        self.closing = true;
        Ok(())
    }
}

#[cfg(all(windows, target_arch = "x86"))]
const WINTUN_DLL_EMBEDDED: &[u8] = include_bytes!("../dependencies/wintun/bin/x86/wintun.dll");
#[cfg(all(windows, target_arch = "x86_64"))]
const WINTUN_DLL_EMBEDDED: &[u8] = include_bytes!("../dependencies/wintun/bin/amd64/wintun.dll");
#[cfg(all(windows, target_arch = "aarch64"))]
const WINTUN_DLL_EMBEDDED: &[u8] = include_bytes!("../dependencies/wintun/bin/arm64/wintun.dll");
#[cfg(all(windows, target_arch = "arm"))]
const WINTUN_DLL_EMBEDDED: &[u8] = include_bytes!("../dependencies/wintun/bin/arm/wintun.dll");

#[cfg(target_os = "windows")]
async fn dll_export() -> anyhow::Result<()> {
    let working_dir = std::env::current_exe()?
        .parent()
        .ok_or(anyhow::anyhow!("Failed to get parent directory"))?
        .to_path_buf();
    let dll_path = working_dir.join("wintun.dll");
    if tokio::fs::try_exists(dll_path.clone()).await? {
        return Ok(());
    } else {
        tokio::fs::write(&dll_path, WINTUN_DLL_EMBEDDED).await?;
    }
    Ok(())
}
