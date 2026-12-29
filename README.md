# iroh-lan

Have a lan party with iroh (iroh-lan = hamachi - account - install)

Just [download](https://github.com/rustonbsd/iroh-lan/releases) the released binaries or build it on Windows, MacOs and Linux and have your self a lan party.

# Video

[![Youtube Video](https://github.com/user-attachments/assets/3d503516-65b6-49b5-a78f-2be2257f430f)](https://www.youtube.com/watch?v=DNtDLPD3WrE)

## Download

Pre-built binaries are available from the [Releases page](https://github.com/rustonbsd/iroh-lan/releases). All builds are produced by GitHub Actions CI/CD.

**Windows**: Download `iroh-lan-ui-windows-x86_64.exe`  
**macOS**: Download `iroh-lan-ui-macos-arm64` (Apple Silicon) or `iroh-lan-ui-macos-x86_64` (Intel)  
**Linux**: Download `iroh-lan-ui-linux-x86_64`

On Linux and macOS, make the binary executable: `chmod +x iroh-lan-ui-*`

Requires admin/sudo rights to create the network interface. No accounts or dependencies required.

> **Version Compatibility**: All peers in a network must use the **same version** of iroh-lan. Different versions might use incompatible network protocol versions and will not connect to each other (see iroh version). When setting up a LAN party, ensure everyone downloads the same release if you want guaranteed connectivity.

# UI

No accounts and no central servers: name a network, choose a password, and you're on a private L3 LAN with anyone who does the same. Networks are remembered and stay connected until you disconnect them.

**Add a network.** Enter a network name and a password, then click `Save and connect`. It does not matter who creates it, everyone using the same name and password ends up in the same network. The first time you need at least one other peer online to get an IP.

**Several networks at once.** Every network gets its own network adapter and its own subnet, so you can be connected to as many as you like.

**Stays connected.** Closing the window keeps the app running in the tray. After quitting or restarting, every network you did not disconnect is joined again, as the same peer and with the same IP as long as nobody else took it.

- `Disconnect` leaves a network until you click `Connect`, also across restarts.
- `Remove` disconnects and forgets the network.
- `Quit` in the tray menu closes the app. Your networks reconnect the next time it starts.

**Reconnect when I turn on this computer** (Windows) starts the app in the tray after you log in. It creates a scheduled task named `iroh-lan` that runs with admin rights, so there is no UAC prompt. Because of that, keep the executable in a folder only admins can write to, such as `Program Files` (the installer does this).

Networks are stored in `networks.json` in the app data folder (`%APPDATA%\com.rustonbd.iroh-lan` on Windows). The file contains the network passwords and your keys **in plain text**. Don't share it, and don't copy it to a second computer: both would claim to be the same peer.

## Example

```rust
use iroh_lan::{RouterIp, network::Network};
use tokio::time::sleep;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // elevate cross platform
    if !self_runas::is_elevated() {
        self_runas::admin()?;
        return Ok(());
    }
    
    // Create or join a self-bootstrapping L3 network.
    // Waits until at least one other peer is found.
    // All of this happens fully automatically.
    // This can take a couple of seconds for new networks because
    // peers need to propagate the mainline records across
    // the world first (see distributed-topic-tracker for details).
    let network = Network::new("network-name", "<password>").await?;

    while matches!(
        network.get_router_state().await?,
        RouterIp::NoIp | RouterIp::AquiringIp(_, _)
    ) {
        sleep(std::time::Duration::from_millis(500)).await;
    }

    println!("my ip is {:?}", network.get_router_state().await?);

    // as long as the network handle is kept alive you have a fully functioning L3 virtual lan proxy like hamachi
}
```

To save networks and keep several of them connected, use `iroh_lan::manager::NetworkManager`:

```rust
let manager = NetworkManager::load("networks.json")?;
manager.start_enabled().await; // everything that was connected last time
let id = manager.add("network-name", "<password>").await?;
println!("{:#?}", manager.list());
manager.disconnect(&id).await?; // stays disconnected after a restart
```

## Run UI

Some notes:
- nodejs with pnpm is used
- tauri v2
- on windows you need to add the [wintun.dll](https://www.wintun.net/), a standalone windows driver to your working dir

Create a lan party:

    cargo tauri dev

## TODOs

- [x] cicd for win, mac and linux (maybe bsd)
- [x] release first version
- [ ] optimize release build and commit tauri dest/ to enable `cargo install iroh-lan-ui` or smth similar (so users can build and run without pnpm and node)
- [ ] professionalize readme.md
- [ ] write a github pages entry about this with pictures and a video tutorial using `minetest`


## Goals
- *pure* p2p hamachi with no servers and no accounts.
- just enter a network name and password and anyone who enters the same will network their L3 (specifically UDP, TCP and ICMP) packages with you as if you are in the same subnet.

## some network infos

Each network uses its own /24 subnet, derived from its name and password:

    network: 10.x.y.0/24 (x = 64 - 254)
    usable host range: 10.x.y.2 - 10.x.y.254
    subnet mask: 255.255.255.0

All peers need version 0.3 or newer. Older versions can't connect to it (0.1 used 172.22.0.0/24 for every network).
