use tokio::process::Command;

#[derive(Debug, Clone, Default)]
pub struct NetworkContext {
    pub gateway_ip: Option<String>,
    pub interface_name: Option<String>,
    pub interface_kind: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub struct NicCounters {
    pub ibytes: u64,
    pub obytes: u64,
}

/// Detects the default gateway IP, active interface name (e.g. en0), and whether it's Wi-Fi or Ethernet.
pub async fn detect_network_context() -> NetworkContext {
    let mut ctx = NetworkContext::default();

    if let Ok(out) = Command::new("/sbin/route")
        .args(["-n", "get", "default"])
        .output()
        .await
        && out.status.success()
    {
        let stdout = String::from_utf8_lossy(&out.stdout);
        for line in stdout.lines() {
            let trimmed = line.trim();
            if let Some(rest) = trimmed.strip_prefix("gateway:") {
                let gw = rest.trim();
                if !gw.is_empty() {
                    ctx.gateway_ip = Some(gw.to_string());
                }
            } else if let Some(rest) = trimmed.strip_prefix("interface:") {
                let iface = rest.trim();
                if !iface.is_empty() {
                    ctx.interface_name = Some(iface.to_string());
                }
            }
        }
    }

    if let Some(ref iface) = ctx.interface_name {
        ctx.interface_kind = Some(detect_interface_kind(iface).await);
    }

    ctx
}

async fn detect_interface_kind(iface: &str) -> String {
    if let Ok(out) = Command::new("/usr/sbin/networksetup")
        .arg("-listallhardwareports")
        .output()
        .await
        && out.status.success()
    {
        let stdout = String::from_utf8_lossy(&out.stdout);
        let mut current_port = String::new();
        for line in stdout.lines() {
            let trimmed = line.trim();
            if let Some(port) = trimmed.strip_prefix("Hardware Port:") {
                current_port = port.trim().to_lowercase();
            } else if let Some(dev) = trimmed.strip_prefix("Device:")
                && dev.trim() == iface
            {
                if current_port.contains("wi-fi") || current_port.contains("airport") {
                    return "wifi".to_string();
                } else if current_port.contains("ethernet")
                    || current_port.contains("lan")
                    || current_port.contains("thunderbolt")
                    || current_port.contains("usb")
                {
                    return "ethernet".to_string();
                } else {
                    return current_port;
                }
            }
        }
    }
    "unknown".to_string()
}

/// Reads cumulative RX/TX bytes for a macOS network interface via `netstat -ibn`.
pub async fn read_nic_counters(iface: &str) -> Option<NicCounters> {
    let out = Command::new("/usr/sbin/netstat")
        .args(["-ibn"])
        .output()
        .await
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    // Header format on macOS:
    // Name  Mtu   Network       Address            Ipkts Ierrs     Ibytes    Opkts Oerrs     Obytes  Coll
    for line in stdout.lines().skip(1) {
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() >= 10 && cols[0] == iface && cols[2].starts_with("<Link#") {
            // Address column may be omitted on some virtual interfaces, so parse from the right:
            // Standard Link row has 11 cols (with Coll) or 10 cols (without Address):
            // Try standard indices first: Ibytes is col 6, Obytes is col 9 when 11 cols.
            if cols.len() == 11 {
                let ibytes = cols[6].parse::<u64>().ok()?;
                let obytes = cols[9].parse::<u64>().ok()?;
                return Some(NicCounters { ibytes, obytes });
            } else if cols.len() == 10 {
                let ibytes = cols[5].parse::<u64>().ok()?;
                let obytes = cols[8].parse::<u64>().ok()?;
                return Some(NicCounters { ibytes, obytes });
            }
        }
    }
    None
}
