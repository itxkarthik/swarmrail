# SwarmRail

SwarmRail is a BitTorrent client written in Go. It implements torrent parsing, tracker announces, peer wire handling, piece scheduling, resume state, and HTTP WebSeed downloads. The TUI uses [Bubble Tea](https://github.com/charmbracelet/bubbletea) for the terminal interface.

![SwarmRail TUI Peer Connections](.docs/img/image1.png)
![SwarmRail TUI Webseed Connections](.docs/img/image2.png)

## Features

- `.torrent` parsing with raw `info` dict hashing
- concurrent HTTP and UDP tracker discovery with bounded fallback
- BEP 15 UDP trackers with retransmission, transaction matching, and IPv6 peers
- IPv6 (BEP 7): one listener for both address families, and each tracker hears from us over IPv4 and IPv6
- `started`, `completed`, and `stopped` tracker events
- periodic tracker reannounce using tracker-provided intervals
- swarm size (seeds and leechers) from announce replies, or from a scrape (BEP 48) when an HTTP tracker leaves them out
- TCP peer handshake, connection diagnostics, and BitTorrent wire protocol
- uTP (BEP 29) with LEDBAT congestion control, tried first with TCP as fallback, so big transfers make way for the rest of your network traffic
- choke-aware, pipelined block requests with snub timeouts and keep-alives
- inbound TCP peer acceptance on the tracker-announced listen port
- automatic port mapping on the home router with PCP, NAT-PMP, or UPnP IGD
- DHT (BEP 5) over IPv4 and IPv6 (BEP 32): trackerless torrents and magnet links, PORT messages
- Local Service Discovery (BEP 14): peers on the same network, by multicast
- encrypted peer connections (MSE/PE), preferred by default, so ISPs cannot spot and throttle the traffic
- rarest-first piece selection with endgame fallback
- SHA1 verification and disk writes
- resume state saved as `.gtstate`, with fast resume: a restart skips hashing data that has not changed
- WebSeed support via BEP 17 and BEP 19
- responsive Bubble Tea/Bubbles TUI with exact progress, speed, ETA, and unified peer/WebSeed sources
- manual tracker reannounce from the TUI with a tracker-friendly cooldown
- many torrents in one session, with a download queue: download and seed slots, force-start, and a session that comes back after a restart
- download and upload rate limits for the whole session, set by flag and changed live from the TUI
- bounded peer-wire frames, upload requests, and filesystem-safe torrent paths
- strict, canonical bencode decoding and sorted-key encoding, covered by fuzz tests

## Layout

```text
cmd/swarmrail/        CLI entrypoint
internal/bencode/     Bencode encoder and decoder
internal/torrent/     Torrent metainfo parsing and infohash logic
internal/tracker/     Concurrent HTTP/UDP announces and peer discovery
internal/peer/        Handshake, wire messages, and peer connections
internal/piece/       Scheduling, verification, writer, and resume state
internal/session/     Periodic discovery and live peer injection
internal/portmap/     PCP, NAT-PMP, and UPnP IGD port mapping
internal/dht/         DHT node: routing table, lookups, announces
internal/udpmux/      One UDP socket per family, shared by the DHT and uTP
internal/utp/         uTP (BEP 29) connections with LEDBAT
internal/netaddr/     Rules for peer addresses learned from other peers
internal/webseed/     HTTP WebSeed sources
internal/tui/         Bubble Tea UI
```

## Build

```bash
go build -o swarmrail ./cmd/swarmrail
```

## Run

```bash
# Add two torrents to the session and run it until Ctrl-C
./swarmrail --output /downloads a.torrent b.torrent

# Run the session again: everything added earlier comes back, in order
./swarmrail

# TUI
./swarmrail --tui --output /downloads path/to/file.torrent

# Three downloads and five seeds at once (the defaults)
./swarmrail --max-downloads 3 --max-seeds 5

# Download, then exit instead of seeding
./swarmrail --no-seed path/to/file.torrent

# The same in a script: exit with status 1 if it takes over two hours,
# not counting the check of data already on disk
./swarmrail --no-seed --give-up-after 2h path/to/file.torrent

# Custom inbound listen port
./swarmrail --port 6881 --output /downloads path/to/file.torrent

# Let the operating system choose an available listen port
./swarmrail --port 0 --output /downloads path/to/file.torrent

# Leave the router alone: no PCP, NAT-PMP, or UPnP port mapping
./swarmrail --no-portmap --output /downloads path/to/file.torrent

# Find peers through trackers only, not the DHT
./swarmrail --no-dht --output /downloads path/to/file.torrent

# Connect to peers over TCP only, not uTP
./swarmrail --no-utp --output /downloads path/to/file.torrent

# Only talk to peers over encrypted connections
./swarmrail --encryption require --output /downloads path/to/file.torrent

# Cap the download at 2 MB/s and the upload at 500 KB/s
./swarmrail --max-down 2M --max-up 500K --output /downloads path/to/file.torrent

# Magnet link (quote it: it contains &)
./swarmrail --output /downloads 'magnet:?xt=urn:btih:...&tr=udp://tracker.example:1337'
```

SwarmRail keeps one session: the torrents added to it, their order in the queue, and the settings. It lives in `swarmrail` under the user config directory (`~/.config/swarmrail` on Linux, `~/Library/Application Support/swarmrail` on macOS, `%AppData%\swarmrail` on Windows): `session.json`, each torrent's metadata in `torrents/`, and the DHT routing table. Settings typed on the command line (`--max-down`, `--max-up`, `--max-downloads`, `--max-seeds`, `--output`, `--port`, `--encryption`, `--no-dht`, `--no-lsd`, `--no-utp`, `--no-portmap`) replace the saved ones and are saved; those left out keep their saved values. `--seed-ratio`, `--seed-time`, `--no-seed` and `--preallocate` apply to the torrents on this command line only; for one already in the session, the seed flags replace its own, and it keeps its folder. Flags go before the torrents. With `--no-seed` this command's torrents need no slot, and SwarmRail exits once they are downloaded; without a torrent, `--no-seed` exits once everything in the session is. A torrent that cannot be added is reported and the rest run; the exit status is then 1. If the config directory cannot be created (no home folder, say), SwarmRail warns and runs without keeping the session. `--output` is the folder new torrents are saved to; the first run uses `~/Downloads` if there is one, else the current directory. Only one SwarmRail runs per session: a second one prints `SwarmRail is already running; add it from the TUI` and exits.

On a restart SwarmRail does not hash a torrent's data again if every one of its files has the size and modification time it had when its pieces were last saved (after the data was flushed to disk); only a torrent whose files changed, even while SwarmRail ran, is checked in full. The check runs each time a torrent starts, not when SwarmRail does: files are open only while their torrent runs, so a paused, queued or finished one can be moved or deleted. If a file is missing (moved, deleted, or on a drive that is not mounted), the torrent stops with an error instead of downloading again; put the file back first if you still have it, then resume the torrent (`p` in the TUI); whatever is still missing downloads again. Size and modification time are a heuristic: a tool that rewrites bytes in place and puts the old time back, a restored backup, or a disk error goes unseen. If a file may have changed that way, or a torrent's data seems wrong, select it in the TUI and press `c`: SwarmRail stops it, hashes all of its data, keeps only the pieces that match, and downloads the rest again.

Torrents take turns. At most `--max-downloads` torrents download at once and `--max-seeds` seed at once (0 is no limit); the rest wait, queued, in the order they were added. A finished download moves to the seed queue and frees its slot. A seed that has sent less than 1 KiB/s for five minutes stops counting against `--max-seeds`, so another can start, but it keeps serving any peer that asks. A torrent that reached its `--seed-ratio` or `--seed-time`, or was added with `--no-seed`, is finished and stops; resuming it seeds on without a limit. Without `--tui`, a terminal shows one line, `N active · M queued · ↓ rate · ↑ rate`, and why a torrent stopped if one fails; anywhere else (a log file, a service) SwarmRail writes a line each time a torrent changes state.

Peer connections are encrypted with Message Stream Encryption (MSE, also called Protocol Encryption), which many ISPs' traffic shaping cannot see through and some swarms require. With the default `--encryption prefer`, SwarmRail encrypts every connection it opens, dials a peer again in plain BitTorrent if the peer hangs up on the key exchange (one that stays silent until the deadline is not retried), and accepts incoming peers either way. `require` refuses anything that is not RC4 encrypted end to end, and `disable` never encrypts. The key exchange is 768-bit Diffie-Hellman, then RC4 with the first 1 KiB of keystream dropped, as the spec says. It hides the traffic; it does not authenticate anyone, and RC4 is weak, so treat it as obfuscation, not privacy. Incoming handshakes are bounded: weak public keys are refused, padding past 512 bytes ends the handshake, and it must finish within 10 seconds.

Rate limits cover the whole session, every torrent together. They count piece data only, in bytes per second with decimal K, M and G (500K is 500,000 bytes/s), and 0 is unlimited. In the TUI, `d` and `u` lower the download and upload limit one step (10K, 20K, 50K, … 100M; the first step down from unlimited is the one below the current speed), `D` and `U` raise it, and past 100M it is unlimited again. Uploads wait for their share before each 16 KiB block is read from disk. Downloads are held back where they start: a block is requested only when the limit allows it, so nothing arrives faster than asked for and peers' connections are never stalled. A webseed fetches a whole piece at full speed, and its next fetch waits until the limit has caught up.

A magnet link needs no tracker: SwarmRail finds peers through the DHT, the link's trackers (`tr=`), and its peers (`x.pe=`), and fetches the metadata from them (BEP 9). With `--no-dht` it needs a tracker or a peer. The fetched metadata is kept with the session; a `<infohash>.torrent` an earlier version left in the output directory is used instead of fetching, with the link's trackers and webseeds replacing its own. If no peer sends it within 10 minutes, the magnet gives up its slot and tries again 10 minutes later. While fetching, SwarmRail announces a placeholder `left` of 16 KiB, because the size is not known yet.

## Test

```bash
go test ./...
go test ./... -race -count=1

# Fuzz a parser that handles untrusted input
go test ./internal/bencode -run '^$' -fuzz '^FuzzDecode$' -fuzztime=1m
```

Fuzz targets: `bencode.FuzzDecode`, `torrent.FuzzParse`, `peer.FuzzReadMessage`, `peer.FuzzParseExtHandshake`, `magnet.FuzzParse`, `metadata.FuzzDecodeMsg`, `pex.FuzzDecode`, `tracker.FuzzParseHTTPResponse`, `tracker.FuzzParseUDPAnnounce`, `dht.FuzzHandle`, `lsd.FuzzParse`, `mse.FuzzAccept`, `utp.FuzzPacket`, and `utp.FuzzHandle`. CI runs `gofmt`, `go vet`, `golangci-lint`, the race-enabled tests, and a short run of each fuzz target.

## Architecture

```mermaid
flowchart TD
    A[.torrent file] --> B[bencode.Decode]
    B --> C[torrent.Parse]
    C --> D[Compute infohash]
    D --> E[3 second concurrent tracker announce]
    D --> F[BEP 17/19 WebSeed discovery]
    D --> Q[Bind inbound TCP listener]
    Q --> R[Validate inbound handshake]
    R --> I
    E --> G[Peer connection batch]
    G -->|usable peers| I[Piece manager]
    G -->|none and no WebSeed| H[10 second tracker fallback]
    H --> J[Merge peers and reconnect once]
    J -->|usable peers| I
    J -->|none| X[Detailed source error]
    F --> I
    I --> K[Peer blocks or HTTP pieces]
    I --> O[Periodic tracker reannounce]
    O --> P[Connect and inject new peers]
    P --> I
    K --> L[SHA1 verification]
    L --> M[Disk write]
    M --> N[Completion map and .gtstate]
```

Tracker announces return candidate addresses, not guaranteed connections. SwarmRail first announces to every tracker concurrently with a three-second budget. If no peer connects and no WebSeed is available, it performs one ten-second fallback announce, merges and deduplicates both peer sets, and attempts one final connection batch.

Before announcing, SwarmRail binds the configured TCP listen port, for IPv4 and IPv6 peers alike, and reports the actual bound port to trackers. Each tracker is announced to over every address family it has (BEP 7), at the same time, so it learns both our addresses; the replies' peers are merged, the longest interval wins, and the announce fails only if every family did. Replies usually carry the swarm's seed and leecher counts (BEP 15 UDP replies always do); when an HTTP tracker's reply leaves them out, SwarmRail scrapes it for this torrent alone (BEP 48: the announce URL's last segment `announce` becomes `scrape`, any passkey kept). The TUI shows the largest counts any tracker reported, since trackers see overlapping peers. Inbound handshakes have a fixed deadline and bounded concurrency; connections with the wrong info hash, the local peer ID, or a duplicate peer identity or endpoint are rejected. Accepted inbound peers enter the same piece manager as outbound peers and can join a download that is waiting without any usable startup connection.

Behind a home router, peers on the internet cannot reach the listen port until the router forwards it. SwarmRail asks the router to: first with PCP (RFC 6887) at the default gateway, falling back to NAT-PMP (RFC 6886) when the gateway only speaks that, then with UPnP IGD found by SSDP. It asks for a two-hour lease, renews it every 20 minutes or at half the granted lease, whichever comes first, and deletes the mapping on exit, within two seconds. Trackers, DHT nodes, and peers on the internet over IPv4 are told the router's port; IPv6 and LAN peers get the listen port. If a renewal comes back on another port, a UPnP mapping on the old port is deleted. PCP nonces derive from a secret in the user cache folder (`swarmrail/pcp.key`, mode 0600), so after a crash or restart SwarmRail can still renew or delete the mapping it left. The TUI shows the method and the public address. When no router answers it tries again every five minutes; `--no-portmap` turns this off. Routers are LAN devices, but their replies are still untrusted: PCP and NAT-PMP replies are only read from the gateway and must match the request, SSDP replies must come from a private address and point only at that address, the device description and the control URL must stay on that host and port, HTTP never follows redirects or uses a proxy, and replies are capped at 2 KiB (SSDP), 64 KiB (description), and 16 KiB (SOAP). Mapping is IPv4 only: IPv6 needs no address translation.

On public torrents SwarmRail is a DHT node (BEP 5) on the listen port number over UDP, IPv4 and IPv6 (BEP 32). It joins through router.bittorrent.com, router.utorrent.com, dht.transmissionbt.com, and dht.libtorrent.org, and keeps its node ID and up to 200 good nodes per family in the user cache folder (`swarmrail/dht-<port>.dat`) for the next start. Every 15 minutes, and every minute while no peer is connected or no node has taken its announce, it looks the torrent up in each address family (`get_peers`, three queries at a time, until the eight nearest nodes have answered) and announces itself to the nearest ones. Partly empty routing-table buckets are refreshed every minute until they fill, full ones every 15 minutes. With port mapping on, the DHT's UDP port is mapped too when the router allows it. Peers that send a PORT message are pinged and join the routing table if they answer. Private torrents never use the DHT (BEP 27); `--no-dht` turns it off. Other nodes are untrusted: datagrams over 1500 bytes are dropped, each IP gets 20 queries at once and then 5 a second (500 a second in all), only nodes that answered a query get into the routing table (eight per bucket, one per IP and per ID), announces need a token tied to the announcer's IP that lasts 5 to 10 minutes, stored peers are capped at 100 per torrent, 2000 torrents and 20000 in all and expire after 30 minutes, and nodes or peers on LAN and loopback addresses are neither taken from nor given to nodes outside them.

On public torrents SwarmRail also looks for peers on the local network (BEP 14): when a torrent starts (at most once a minute) and every five minutes it announces the torrent and its listen port to the multicast groups 239.192.152.143:6771 and [ff15::efc0:988f]:6771, which never leave the LAN, and connects to neighbours that announce the same torrent. Only announces from an address on one of our own networks are taken; our own, marked by a random cookie, are ignored. A firewall must let in UDP port 6771 (with ufw: `sudo ufw allow 6771/udp`). Private torrents never use it (BEP 27); `--no-lsd` turns it off, for example on a shared Wi-Fi where you would rather not tell everyone what you download.

SwarmRail connects to peers over uTP (BEP 29), a transport over UDP whose LEDBAT congestion control backs off as soon as it sees queues building up on the path, aiming at 100 ms of added delay: a download then leaves room for calls, games, and browsing. Each peer is dialled over uTP first; if it has not answered within a second, or uTP fails, TCP is tried too, and the first to finish the handshake is kept. A peer serving another torrent, or turning out to be us, is not tried again over TCP. Inbound peers are accepted over both, and a peer reaching us over both still gets one connection. uTP uses the listen port number over UDP, the same socket as the DHT, so a firewall must let in UDP as well as TCP on the listen port (with ufw: `sudo ufw allow 6881/udp`); with port mapping on, the router maps it too. Private torrents use uTP as well. SwarmRail asks for a 4 MiB UDP receive buffer, so that fast uTP downloads do not lose packets; Linux grants at most `net.core.rmem_max`, often only 208 KiB, and `sudo sysctl -w net.core.rmem_max=4194304` allows it all until the next boot. `--no-utp` connects over TCP only. The TUI shows uTP peers as `peer/in-utp` and `peer/out-utp`. Peers are untrusted here too: at most 512 uTP connections, 64 still in their handshake, 10 new ones per IP a second, and 1 MiB buffered each way per connection.

During a download, SwarmRail reannounces using the tracker-provided interval. Periodic requests include current verified `downloaded` and `left` values, omit the startup event, and use a ten-second request timeout. Newly returned addresses are deduplicated against previously attempted peers; successful connections are added to the active piece manager without restarting the download. Failed periodic rounds retry after five minutes.

In TUI mode, press `r` to request an immediate reannounce. Manual, startup, and periodic attempts share a 60-second cooldown; the status line reports the remaining wait when a request is too early. Press `q` to cancel cleanly and persist verified progress.

Resume state is stored beside the payload as `<torrent-name>.<12-character-infohash>.gtstate`. Unless fast resume applies (see above), every piece marked complete is rehashed from disk before it is trusted. Legacy `<torrent-name>.gtstate` files are verified and migrated automatically. Separate SwarmRail processes are safe when their torrents resolve to different payload directories, whether or not those directories share a parent; concurrent writes to the same payload directory are unsupported.

The client uses one peer ID for tracker announces and all handshakes, and rejects connections that turn out to be to itself. Once a peer connection starts, one writer goroutine serializes every outbound wire message. Our bitfield is always the first message after the handshake, and a peer that sends its bitfield late is disconnected. `Interested` is sent only when a peer has a piece we lack.

Choking is a normal state change. While a peer chokes us, its worker waits; on unchoke it requests again. Up to 32 block requests are kept in flight per peer. A choke, a 60-second snub timeout, or the piece completing elsewhere releases the piece, and outstanding requests are cancelled. Only blocks that answer a request we sent are accepted. The writer sends a keep-alive after 90 seconds of silence, and the reader drops a peer after 3 minutes without any frame.

On public torrents, peers exchange addresses with PEX (BEP 11): once a minute each peer that supports it hears which peers we connected to or dropped, at most 50 of each, and a peer sending more often than every 45 seconds is ignored. Only peers we are actually connected to are advertised, and addresses learned by PEX are dialled after tracker and magnet-link addresses that are equally due. Private torrents never use PEX. When two peers dial each other at once, both keep the connection opened by the lower peer ID.

When the last piece verifies, SwarmRail announces `completed`; on exit it announces `stopped`, with a 2-second limit so an unreachable tracker cannot delay shutdown.

Torrent metadata, tracker replies, and peer messages are treated as untrusted input. Bencode is decoded strictly: string lengths cannot overflow, non-canonical integers, lengths, and duplicate keys are rejected, and nesting is limited to 64 levels. Names and multi-file path components cannot select absolute or parent paths, file-length arithmetic is checked for overflow, peer message allocation is capped, fixed-shape payloads are validated, and upload requests cannot cross a verified piece boundary or exceed 16 KiB.

Progress and throughput are intentionally separate: verified piece bytes drive completion, while accepted peer and WebSeed payload bytes feed a rolling three-second speed calculation. Successfully served peer payload is tracked separately and included in subsequent tracker announces.

## Not Yet Supported

- BitTorrent v2

## License

MIT © 2026 Karthik Das

See [LICENSE.md](LICENSE.md) for the full text.
