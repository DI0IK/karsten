use std::ffi::CString;
use std::net::{IpAddr, Ipv4Addr, UdpSocket};
use std::os::fd::{AsRawFd, FromRawFd};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use rand::RngExt;
use tokio::sync::oneshot;
use tracing::{debug, warn};

fn make_ifreq(iface: &str) -> Result<libc::ifreq> {
    if iface.len() >= libc::IFNAMSIZ {
        bail!("Interface name '{iface}' too long");
    }
    let mut ifr: libc::ifreq = unsafe { std::mem::zeroed() };
    for (dst, &b) in ifr.ifr_name.iter_mut().zip(iface.as_bytes()) {
        *dst = b as libc::c_char;
    }
    Ok(ifr)
}

fn sockaddr_in(ip: Ipv4Addr) -> libc::sockaddr {
    let mut sa: libc::sockaddr_in = unsafe { std::mem::zeroed() };
    sa.sin_family = libc::AF_INET as libc::sa_family_t;
    sa.sin_addr.s_addr = u32::from_ne_bytes(ip.octets());
    unsafe { std::mem::transmute(sa) }
}

/// Bring `iface` up using `SIOCGIFFLAGS`/`SIOCSIFFLAGS` (`IFF_UP` only).
pub fn set_iface_up(iface: &str) -> Result<()> {
    let sock = UdpSocket::bind("0.0.0.0:0").context("Failed to open AF_INET ioctl socket")?;
    let fd = sock.as_raw_fd();

    let mut ifr = make_ifreq(iface)?;
    unsafe {
        if libc::ioctl(fd, libc::SIOCGIFFLAGS as _, &mut ifr) < 0 {
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("SIOCGIFFLAGS failed on {iface}"));
        }
        ifr.ifr_ifru.ifru_flags |= libc::IFF_UP as libc::c_short;
        if libc::ioctl(fd, libc::SIOCSIFFLAGS as _, &ifr) < 0 {
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("SIOCSIFFLAGS failed on {iface}"));
        }
    }
    Ok(())
}

/// Bring `iface` up and assign `ip/netmask` using `SIOCSIFFLAGS`/`SIOCSIFADDR`/`SIOCSIFNETMASK`.
pub fn set_iface_ipv4(iface: &str, ip: Ipv4Addr, netmask: Ipv4Addr) -> Result<()> {
    let sock = UdpSocket::bind("0.0.0.0:0").context("Failed to open AF_INET ioctl socket")?;
    let fd = sock.as_raw_fd();

    let mut ifr = make_ifreq(iface)?;
    unsafe {
        if libc::ioctl(fd, libc::SIOCGIFFLAGS as _, &mut ifr) < 0 {
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("SIOCGIFFLAGS failed on {iface}"));
        }
        ifr.ifr_ifru.ifru_flags |= libc::IFF_UP as libc::c_short;
        if libc::ioctl(fd, libc::SIOCSIFFLAGS as _, &ifr) < 0 {
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("SIOCSIFFLAGS failed on {iface}"));
        }

        ifr.ifr_ifru.ifru_addr = sockaddr_in(ip);
        if libc::ioctl(fd, libc::SIOCSIFADDR as _, &ifr) < 0 {
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("SIOCSIFADDR failed on {iface}"));
        }

        ifr.ifr_ifru.ifru_netmask = sockaddr_in(netmask);
        if libc::ioctl(fd, libc::SIOCSIFNETMASK as _, &ifr) < 0 {
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("SIOCSIFNETMASK failed on {iface}"));
        }
    }
    Ok(())
}

fn read_iface_mac(iface: &str) -> Result<[u8; 6]> {
    let raw = std::fs::read_to_string(format!("/sys/class/net/{iface}/address"))
        .with_context(|| format!("Failed to read MAC for {iface}"))?;
    let mut mac = [0u8; 6];
    let parts: Vec<&str> = raw.trim().split(':').collect();
    if parts.len() != 6 {
        bail!("Invalid MAC '{raw}' for {iface}");
    }
    for (i, p) in parts.iter().enumerate() {
        mac[i] = u8::from_str_radix(p, 16)?;
    }
    Ok(mac)
}

fn ipv4_checksum(hdr: &[u8]) -> u16 {
    let mut sum: u32 = 0;
    for chunk in hdr.chunks_exact(2) {
        sum += u16::from_be_bytes([chunk[0], chunk[1]]) as u32;
    }
    while (sum >> 16) != 0 {
        sum = (sum & 0xFFFF) + (sum >> 16);
    }
    !(sum as u16)
}

fn build_dhcp_ip_udp_packet(dhcp_payload: &[u8]) -> Vec<u8> {
    let udp_len = (8 + dhcp_payload.len()) as u16;
    let total_len = (20 + udp_len) as u16;
    let mut pkt = vec![0u8; total_len as usize];

    // IPv4 header
    pkt[0] = 0x45;
    pkt[2..4].copy_from_slice(&total_len.to_be_bytes());
    pkt[8] = 64; // TTL
    pkt[9] = 17; // UDP
    pkt[16..20].copy_from_slice(&[255, 255, 255, 255]); // dst 255.255.255.255
    let csum = ipv4_checksum(&pkt[..20]);
    pkt[10..12].copy_from_slice(&csum.to_be_bytes());

    // UDP header: src=68, dst=67, checksum=0 (optional for IPv4)
    pkt[20..22].copy_from_slice(&68u16.to_be_bytes());
    pkt[22..24].copy_from_slice(&67u16.to_be_bytes());
    pkt[24..26].copy_from_slice(&udp_len.to_be_bytes());
    pkt[28..].copy_from_slice(dhcp_payload);
    pkt
}

struct DhcpLease {
    yiaddr: Ipv4Addr,
    netmask: Ipv4Addr,
    server_id: Ipv4Addr,
    router: Option<Ipv4Addr>,
}

fn parse_dhcp_reply(
    ip_pkt: &[u8],
    expected_xid: [u8; 4],
    expected_mac: [u8; 6],
) -> Option<(u8, DhcpLease)> {
    if ip_pkt.len() < 28 || (ip_pkt[0] >> 4) != 4 || ip_pkt[9] != 17 {
        return None;
    }
    let ihl = ((ip_pkt[0] & 0x0F) as usize) * 4;
    if ip_pkt.len() < ihl + 8 {
        return None;
    }
    let src_port = u16::from_be_bytes([ip_pkt[ihl], ip_pkt[ihl + 1]]);
    let dst_port = u16::from_be_bytes([ip_pkt[ihl + 2], ip_pkt[ihl + 3]]);
    if src_port != 67 || dst_port != 68 {
        return None;
    }
    let bootp = &ip_pkt[ihl + 8..];
    if bootp.len() < 240
        || bootp[0] != 2
        || bootp[4..8] != expected_xid
        || bootp[28..34] != expected_mac
    {
        return None;
    }
    if bootp[236..240] != [99, 130, 83, 99] {
        return None;
    }

    let yiaddr = Ipv4Addr::new(bootp[16], bootp[17], bootp[18], bootp[19]);
    let siaddr = Ipv4Addr::new(bootp[20], bootp[21], bootp[22], bootp[23]);
    let mut msg_type = None;
    let mut netmask = Ipv4Addr::new(255, 255, 255, 0);
    let mut server_id = siaddr;
    let mut router = None;

    let opts = &bootp[240..];
    let mut i = 0;
    while i < opts.len() {
        let code = opts[i];
        if code == 255 {
            break;
        }
        if code == 0 {
            i += 1;
            continue;
        }
        if i + 1 >= opts.len() {
            break;
        }
        let len = opts[i + 1] as usize;
        if i + 2 + len > opts.len() {
            break;
        }
        let val = &opts[i + 2..i + 2 + len];
        match (code, len) {
            (53, 1..) => msg_type = Some(val[0]),
            (1, 4) => netmask = Ipv4Addr::new(val[0], val[1], val[2], val[3]),
            (3, 4..) => router = Some(Ipv4Addr::new(val[0], val[1], val[2], val[3])),
            (54, 4) => server_id = Ipv4Addr::new(val[0], val[1], val[2], val[3]),
            _ => {}
        }
        i += 2 + len;
    }

    Some((
        msg_type?,
        DhcpLease {
            yiaddr,
            netmask,
            server_id,
            router,
        },
    ))
}

/// Pure-Rust AF_PACKET DHCPv4 client for `p2p-*` interfaces when the peer is Group Owner.
/// Assigns the leased IPv4/netmask without modifying `/etc/resolv.conf` or the default route.
pub fn run_minimal_dhcp_client(iface: &str) -> Result<(IpAddr, IpAddr)> {
    // Ensure interface is up before opening AF_PACKET
    set_iface_up(iface)?;
    let mac = read_iface_mac(iface)?;
    let c_iface = CString::new(iface)?;
    let ifindex = unsafe { libc::if_nametoindex(c_iface.as_ptr()) };
    if ifindex == 0 {
        bail!("if_nametoindex failed for {iface}");
    }

    let fd = unsafe {
        libc::socket(
            libc::AF_PACKET,
            libc::SOCK_DGRAM | libc::SOCK_CLOEXEC,
            (libc::ETH_P_IP as u16).to_be() as libc::c_int,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error()).context("AF_PACKET socket failed");
    }

    struct FdGuard(libc::c_int);
    impl Drop for FdGuard {
        fn drop(&mut self) {
            unsafe {
                libc::close(self.0);
            }
        }
    }
    let _guard = FdGuard(fd);

    let tv = libc::timeval {
        tv_sec: 0,
        tv_usec: 300_000,
    };
    unsafe {
        if libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_RCVTIMEO,
            &tv as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::timeval>() as libc::socklen_t,
        ) < 0
        {
            return Err(std::io::Error::last_os_error())
                .context("AF_PACKET setsockopt(SO_RCVTIMEO) failed");
        }
    }

    let mut sll: libc::sockaddr_ll = unsafe { std::mem::zeroed() };
    sll.sll_family = libc::AF_PACKET as libc::sa_family_t;
    sll.sll_protocol = (libc::ETH_P_IP as u16).to_be();
    sll.sll_ifindex = ifindex as libc::c_int;
    sll.sll_halen = 6;
    sll.sll_addr[..6].copy_from_slice(&[0xFF; 6]);

    unsafe {
        if libc::bind(
            fd,
            &sll as *const _ as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_ll>() as libc::socklen_t,
        ) < 0
        {
            return Err(std::io::Error::last_os_error()).context("AF_PACKET bind failed");
        }
    }

    let xid: [u8; 4] = rand::rng().random();
    let send_pkt = |payload: &[u8]| -> Result<()> {
        let pkt = build_dhcp_ip_udp_packet(payload);
        let rc = unsafe {
            libc::sendto(
                fd,
                pkt.as_ptr() as *const libc::c_void,
                pkt.len(),
                0,
                &sll as *const _ as *const libc::sockaddr,
                std::mem::size_of::<libc::sockaddr_ll>() as libc::socklen_t,
            )
        };
        if rc < 0 {
            return Err(std::io::Error::last_os_error()).context("AF_PACKET sendto failed");
        }
        Ok(())
    };

    let build_bootp = |opts: &[u8]| -> Vec<u8> {
        let mut bootp = vec![0u8; 240 + opts.len()];
        bootp[0] = 1; // BOOTREQUEST
        bootp[1] = 1; // Ethernet
        bootp[2] = 6; // HLEN
        bootp[4..8].copy_from_slice(&xid);
        bootp[10..12].copy_from_slice(&0x8000u16.to_be_bytes()); // Broadcast flag
        bootp[28..34].copy_from_slice(&mac);
        bootp[236..240].copy_from_slice(&[99, 130, 83, 99]);
        bootp[240..].copy_from_slice(opts);
        bootp
    };

    let recv_dhcp = |rx_buf: &mut [u8]| -> Option<(u8, DhcpLease)> {
        let mut from: libc::sockaddr_ll = unsafe { std::mem::zeroed() };
        let mut from_len = std::mem::size_of::<libc::sockaddr_ll>() as libc::socklen_t;
        let n = unsafe {
            libc::recvfrom(
                fd,
                rx_buf.as_mut_ptr() as *mut libc::c_void,
                rx_buf.len(),
                0,
                &mut from as *mut _ as *mut libc::sockaddr,
                &mut from_len,
            )
        };
        if n <= 0 || from.sll_pkttype == libc::PACKET_OUTGOING {
            return None;
        }
        parse_dhcp_reply(&rx_buf[..n as usize], xid, mac)
    };

    let discover = build_bootp(&[53, 1, 1, 55, 2, 1, 3, 255]);
    let deadline = Instant::now() + Duration::from_secs(12);
    let mut rx_buf = [0u8; 1500];
    let mut offer: Option<DhcpLease> = None;

    while Instant::now() < deadline && offer.is_none() {
        if let Err(e) = send_pkt(&discover) {
            debug!("Transient DHCPDISCOVER send error on {iface}: {e:#}");
            std::thread::sleep(Duration::from_millis(250));
            continue;
        }
        let next_retry = Instant::now() + Duration::from_millis(1200);
        while Instant::now() < next_retry.min(deadline) {
            if let Some((2, lease)) = recv_dhcp(&mut rx_buf) {
                offer = Some(lease);
                break;
            }
        }
    }

    let offer = offer.context("Timed out waiting for DHCPOFFER on P2P interface")?;
    let yi = offer.yiaddr.octets();
    let si = offer.server_id.octets();
    let request = build_bootp(&[
        53, 1, 3, // DHCPREQUEST
        50, 4, yi[0], yi[1], yi[2], yi[3], // Requested IP
        54, 4, si[0], si[1], si[2], si[3], // Server ID
        255,
    ]);

    let mut ack: Option<DhcpLease> = None;
    while Instant::now() < deadline && ack.is_none() {
        if let Err(e) = send_pkt(&request) {
            debug!("Transient DHCPREQUEST send error on {iface}: {e:#}");
            std::thread::sleep(Duration::from_millis(250));
            continue;
        }
        let next_retry = Instant::now() + Duration::from_millis(1200);
        while Instant::now() < next_retry.min(deadline) {
            if let Some((msg_type, lease)) = recv_dhcp(&mut rx_buf) {
                if msg_type == 5 {
                    ack = Some(lease);
                    break;
                } else if msg_type == 6 {
                    bail!("Received DHCPNAK on P2P interface {iface}");
                }
            }
        }
    }

    let lease = ack.context("Timed out waiting for DHCPACK on P2P interface")?;
    set_iface_ipv4(iface, lease.yiaddr, lease.netmask)?;
    let peer_ip = lease.router.unwrap_or(lease.server_id);
    Ok((IpAddr::V4(lease.yiaddr), IpAddr::V4(peer_ip)))
}

fn bind_dhcp_server_socket(iface: &str) -> Result<UdpSocket> {
    let c_iface = CString::new(iface)?;
    let fd = unsafe {
        libc::socket(
            libc::AF_INET,
            libc::SOCK_DGRAM | libc::SOCK_CLOEXEC,
            libc::IPPROTO_UDP,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error()).context("DHCP server socket() failed");
    }

    // SAFETY: fd is a newly created valid UDP socket owned by us.
    let sock = unsafe { UdpSocket::from_raw_fd(fd) };
    let one: libc::c_int = 1;
    unsafe {
        if libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_REUSEADDR,
            &one as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        ) < 0
        {
            return Err(std::io::Error::last_os_error()).context("SO_REUSEADDR failed");
        }
        if libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_BROADCAST,
            &one as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        ) < 0
        {
            return Err(std::io::Error::last_os_error()).context("SO_BROADCAST failed");
        }
        if libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_BINDTODEVICE,
            c_iface.as_ptr() as *const libc::c_void,
            c_iface.as_bytes_with_nul().len() as libc::socklen_t,
        ) < 0
        {
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("SO_BINDTODEVICE({iface}) failed"));
        }

        let mut addr: libc::sockaddr_in = std::mem::zeroed();
        addr.sin_family = libc::AF_INET as libc::sa_family_t;
        addr.sin_port = 67u16.to_be();
        addr.sin_addr.s_addr = 0; // INADDR_ANY
        if libc::bind(
            fd,
            &addr as *const _ as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
        ) < 0
        {
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("bind(0.0.0.0:67, dev={iface}) failed"));
        }
    }
    Ok(sock)
}

/// Minimal single-lease DHCPv4 responder (192.168.49.2) for when the laptop becomes P2P GO.
pub fn run_minimal_dhcp_server(iface: &str, mut stop_rx: oneshot::Receiver<()>) {
    let sock = match bind_dhcp_server_socket(iface) {
        Ok(s) => s,
        Err(e) => {
            warn!("Could not bind DHCP port 67 on {iface}: {e:#}");
            return;
        }
    };
    let _ = sock.set_read_timeout(Some(Duration::from_millis(500)));

    let mut buf = [0u8; 576];
    let server_ip = [192u8, 168, 49, 1];
    let offer_ip = [192u8, 168, 49, 2];

    while matches!(stop_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)) {
        let Ok((n, _src)) = sock.recv_from(&mut buf) else {
            continue;
        };
        if n < 240 || buf[0] != 1 || buf[236..240] != [99, 130, 83, 99] {
            continue;
        }
        let msg_type = find_dhcp_msg_type(&buf[240..n]);
        let reply_type = match msg_type {
            Some(1) => 2u8,
            Some(3) => 5u8,
            _ => continue,
        };
        let mut resp = [0u8; 300];
        resp[0] = 2;
        resp[1] = buf[1];
        resp[2] = buf[2];
        resp[4..8].copy_from_slice(&buf[4..8]);
        resp[16..20].copy_from_slice(&offer_ip);
        resp[20..24].copy_from_slice(&server_ip);
        resp[28..44].copy_from_slice(&buf[28..44]);
        resp[236..240].copy_from_slice(&[99, 130, 83, 99]);
        let opts = [
            53, 1, reply_type,
            54, 4, 192, 168, 49, 1,
            1, 4, 255, 255, 255, 0,
            3, 4, 192, 168, 49, 1,
            51, 4, 0, 0, 14, 16,
            255,
        ];
        resp[240..240 + opts.len()].copy_from_slice(&opts);
        let _ = sock.send_to(&resp[..240 + opts.len()], "255.255.255.255:68");
    }
}

fn find_dhcp_msg_type(opts: &[u8]) -> Option<u8> {
    let mut i = 0;
    while i < opts.len() {
        let code = opts[i];
        if code == 255 {
            break;
        }
        if code == 0 {
            i += 1;
            continue;
        }
        if i + 1 >= opts.len() {
            break;
        }
        let len = opts[i + 1] as usize;
        if code == 53 && len >= 1 && i + 2 < opts.len() {
            return Some(opts[i + 2]);
        }
        i += 2 + len;
    }
    None
}
