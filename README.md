# Campus Network

<img src="assets/banner.svg" alt="Campus Network" width="100%">

[![checks](https://github.com/sulemanliaqat17-maker/campus-network/actions/workflows/checks.yml/badge.svg)](https://github.com/sulemanliaqat17-maker/campus-network/actions/workflows/checks.yml)

Two computer networks projects for a university with six campuses: the network itself, and a messaging system that runs over one.

## Messaging system

A C server that signs in several campuses at once, passes messages between them and tracks who is online.

```mermaid
flowchart LR
  L[Lahore] <-- TCP --> S((Central server))
  K[Karachi] <-- TCP --> S
  P[Peshawar] <-- TCP --> S
  L -. UDP heartbeat .-> S
  S -. UDP announcement .-> K
```

- One thread for each connected campus, with a lock around the shared list of connections.
- TCP carries sign-in and messages. UDP carries heartbeats and announcements.
- An admin console lists connected campuses and sends announcements to all of them.

```bash
cd messaging
make
./server      # in one terminal
./client      # in another
```

On a Mac, turn off AirPlay Receiver first, because it also uses port 5000.

The campus names and sample passwords are in the `creds` list in [`server.c`](messaging/server.c). They are placeholders for a demo that runs on one machine. A real system would store hashed passwords and encrypt the traffic.

## Network design

[`six-campus-network.pkt`](network-design/six-campus-network.pkt) opens in Cisco Packet Tracer.

- Hub-and-spoke layout, with a backup link between two campuses.
- OSPF and EIGRP routing.
- Address ranges sized to each site with VLSM.
- VLANs to separate departments, with DHCP, NAT and access rules.

## Team

- **Network design:** Muhammad Suleman and Muhammad Sumair
- **Messaging system:** Muhammad Suleman, Muhammad Sumair, Hafiz Taha and Khuzaima

---

Built by [Muhammad Suleman](https://github.com/sulemanliaqat17-maker). [See more of my work](https://muhammad-suleman-ai.vercel.app).
