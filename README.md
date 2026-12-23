# MDP: Low-Latency Market Data Feed Handler

[![CI](https://github.com/junhuabrave/mdp/actions/workflows/ci.yml/badge.svg)](https://github.com/junhuabrave/mdp/actions/workflows/ci.yml)

Java 21 feed handler for exchange and crypto market data: **CME MDP 3.0**, **Euronext Optiq MDG** and **Binance spot**, normalized into one SBE schema. It is built on **Aeron**, **SBE**, **Agrona** and **Netty**, with OpenTelemetry → Prometheus → Grafana observability.

- **Zero allocation on the hot path**, measured with zero bytes over 4M packets (see [latency profile](#latency-profile)).
- **A/B line arbitration**: first arrival wins, a reorder buffer holds early packets, gaps are declared after a timeout, and sequence resets are handled with epochs.
- **Data resilience**: per-instrument (CME RptSeq) and channel-level gap detection, snapshot recovery, and explicit `BOOK_STALE` / `RECOVERY_COMPLETE` events downstream.
- **One codebase, two deployment shapes**: all-in-one JVM, or split gateway → normalizer → consumers over Aeron.
- **A separate market data API**: one client session across CME and crypto, which can be restarted or killed without the feeds noticing.
- **Pluggable venues** through a `FeedProtocol` SPI, for both multicast packet feeds (CME, Optiq) and WebSocket/REST sessions (Binance: per-symbol snapshot-plus-diff sync, checked against live Binance books).

Architecture, the resilience model and the review log are in [DESIGN.md](DESIGN.md).
The serving layer (subscription API and entitlements, with history to come) and crypto venues are designed in [docs/DESIGN-API-CRYPTO.md](docs/DESIGN-API-CRYPTO.md).

```
 UDP A ─┐                                    ┌─ ring buffer ─▶ BookManager ─▶ your listener     (all-in-one)
 UDP B ─┼─▶ LineArbitrator ─▶ FeedDecoder ──▶┤
 Snap  ─┘   dedupe/reorder/    (CME | Optiq)  └─ Aeron ──────▶ consumers in other processes   (split)
            gap detect         recovery
                     counters (Aeron CnC) ──▶ OTel exporter / observer sidecar ──▶ Collector ─▶ Prometheus ─▶ Grafana
```

## Modules

| Module | Contents |
|---|---|
| `mdp-schema` | Normalized SBE schema (`BookUpdate`, `Trade`, `InstrumentStatus`, `InstrumentDefinition`, `FeedEvent`) |
| `mdp-client` | Consumer side, with no feed code: `BookManager`, `PriceLevelBook`, `RecoveringBookStream` (joins late, repairs gaps from the normalized snapshot loop), `MdpStreamClient` |
| `mdp-core` | Transports (UDP multicast/unicast, Aeron, pcap/pcapng replay, in-memory), `LineArbitrator`, recovery helpers, sinks (ring buffer, Aeron, inline), `BookManager`, agents, metrics |
| `mdp-cme` | CME MDP 3.0 schema subset, `CmeFeedDecoder` (RptSeq recovery), `CmePacketWriter` |
| `mdp-euronext` | Optiq MDG schema subset, `OptiqFeedDecoder` (snapshot and buffered-replay recovery), `OptiqPacketWriter` |
| `mdp-crypto-core` | Crypto venue building blocks: `PriceBook` (full depth, emits CME-style top-N levels), allocation-free JSON and decimal parsing, Netty `WsConnection`, REST `SnapshotFetcher`, per-IP `WeightBudget` |
| `mdp-binance` | `BinanceChannel`: depth diffs and trades over one WebSocket, REST snapshots, per-symbol sync and resync; `FakeBinanceVenue` test fixture |
| `mdp-api` | Market data API over WebSocket: snapshot-then-updates per client, conflation of slow clients, entitlements. Its own process and launcher; the build fails if it and the feed depend on each other |
| `mdp-otel` | `OtelCountersExporter`: counters, gauges and latency percentiles over OTLP, plus JVM runtime metrics |
| `mdp-app` | Launcher for every role, `FeedSimulator` (loss injection), `LatencyBenchmark` |
| `config/` | Example properties for each role |
| `deploy/` | docker-compose: OTel Collector, Prometheus (with alert rules), Grafana (provisioned dashboard) |

## Quickstart

Requires JDK 21.

```bash
./gradlew build                      # SBE codegen, compile, 77 tests (incl. end-to-end UDP, capture replay, late-joining consumer, fake Binance venue, API restart)
./gradlew installDist                # launchers: mdp-app/build/install/mdp-app/bin/mdp-app and the API's, mdp-api/build/install/mdp-api/bin/mdp-api
```

### 1. Observability stack

```bash
docker compose -f deploy/docker-compose.yml up -d     # or: podman-compose -f deploy/docker-compose.yml up -d
```

Grafana is at http://localhost:3000, under Dashboards → Market Data → **MDP Feed Handler**. Prometheus is at http://localhost:9090, under Alerts.

### 2. All-in-one handler plus simulated CME feed

Run the handler and the simulator in separate terminals:

```bash
mdp-app/build/install/mdp-app/bin/mdp-app config/all-in-one-cme.properties
```

```bash
mdp-app/build/install/mdp-app/bin/mdp-app simulate config/simulator-cme.properties
```

The simulator sends 20k packets/s across 50 instruments. It drops 1% of packets independently on line A and on line B; arbitration fills each loss from the other line. It also forces 0.002% of packets to drop on both lines. Real gaps come from those forced drops plus the 0.01% of packets the two independent 1% losses happen to share. Each gap causes snapshot recovery.

In a 45 s soak against the stack (about 800k packets), 18k single-line losses were all filled from the other line. 121 packets were lost on both lines, producing 117 channel gaps, every one recovered from the snapshot loop within 465 ms. Late arrivals were 0, so the gap timeout never fired too early. Both behaviors show on the dashboard. For Euronext, use `all-in-one-optiq.properties` and `simulator-optiq.properties`.

### 3. Split deployment

Run each component in its own terminal, in this order:

```bash
mdp-app/build/install/mdp-app/bin/mdp-app config/media-driver.properties   # standalone Aeron driver
```

```bash
mdp-app/build/install/mdp-app/bin/mdp-app config/consumer.properties       # strategy side (run N of these)
```

```bash
mdp-app/build/install/mdp-app/bin/mdp-app config/normalizer-cme.properties # decode + recover
```

```bash
mdp-app/build/install/mdp-app/bin/mdp-app config/gateway-cme.properties    # A/B lines -> Aeron
```

```bash
mdp-app/build/install/mdp-app/bin/mdp-app config/observer.properties       # metrics sidecar (reads Aeron CnC)
```

```bash
mdp-app/build/install/mdp-app/bin/mdp-app simulate config/simulator-cme.properties
```

The normalizer also publishes a **normalized snapshot loop** (stream 1002): full book images on a separate stream. Consumers configured with `mdp.input.snapshot.streamId` can start at any time and repair gaps without asking the feed, and they subscribe untethered so a slow consumer can never slow the normalizer.

In split mode, the hot processes run no exporter at all. Their counters live in the media driver's shared memory, and the `observer` sidecar exports them, together with Aeron's own driver counters.

### 4. Replay a capture

Any line URI can be a capture file instead of a socket: `pcap:<file>?dst=<group>:<port>&speed=1|N|max`. Lines of one channel that name the same file replay in captured order, so A/B arbitration and snapshot recovery behave as they did on the wire. Classic pcap and pcapng are both supported, with Ethernet (including VLAN tags), Linux cooked or raw IP framing.

Record the simulator's feed (after loss injection) instead of sending it:

```bash
JAVA_OPTS="-Dsim.pcap.out=captures/cme-310.pcap -Dsim.pcap.only=true -Dsim.durationSeconds=30" mdp-app/build/install/mdp-app/bin/mdp-app simulate config/simulator-cme.properties
```

Then replay it, or a real capture with CME's group:port per line:

```bash
mdp-app/build/install/mdp-app/bin/mdp-app config/replay-cme.properties
```

When the file ends, the log prints a summary of packets delivered per line and packets skipped (unmatched, non-UDP, fragments, truncated). Use `speed=max` for fast regression runs. `DeploymentModesTest` replays a lossy capture twice and checks the books come out identical.

### 5. Crypto: Binance spot

```bash
mdp-app/build/install/mdp-app/bin/mdp-app config/all-in-one-binance.properties
```

This connects to Binance's public market-data endpoints (no API key). Each symbol syncs as Binance documents: buffer the diffs, take a REST snapshot, check `U`/`u`, then replay. A gap in update ids, a disconnect or a top of book that moves past the snapshot makes only the affected symbols stale until they resync. REST snapshots are rate limited per IP, and `Retry-After` is honored on 429 and 418. Books and trades come out in the same normalized schema as CME, so the split deployment, the snapshot loop and late-joining consumers work unchanged (`mdp.mode=normalizer`).

To check the books against Binance itself (each checkpoint fetches a fresh `GET /api/v3/depth` and compares it, brought forward with an independent reference book):

```bash
./gradlew :mdp-binance:test --tests '*BinanceLiveCheck*' -Dmdp.live=true -Dmdp.live.seconds=60
```

### 6. Market data API

The API is a separate process that reads the normalized streams of any number of feeds. With the split deployment of step 3 running, start a Binance feed next to it, then the API:

```bash
mdp-app/build/install/mdp-app/bin/mdp-app config/normalizer-binance.properties
```

```bash
mdp-api/build/install/mdp-api/bin/mdp-api config/api.properties
```

The demo client holds a CME future and a crypto pair in one session (the entitlement file defines this demo token):

```bash
MDP_API_TOKEN=demo-token mdp-api/build/install/mdp-api/bin/mdp-api client ws://127.0.0.1:8090/v1/stream ESZ6@CME BTCUSDT@BINANCE
```

Kill and restart the API and the feeds carry on; kill a feed and its books turn stale at the client until it is back. `ESZ6@CME` here is a label for the simulator's instrument 1. It turns stale for a moment a few times a second, because the example simulator loses packets on both lines on purpose (`-Dsim.loss.a=0 -Dsim.loss.b=0 -Dsim.loss.both=0` stops that). At Aeron's default term length each stream takes about 200 MB of disk, so this demo needs roughly 2 GB free; add `?term-length=16m` to the `aeron:ipc` output channels to use a quarter of that.

**Protocol** (`ws://host:port/v1/stream`, JSON text frames). The client sends:

```json
{"op":"auth","token":"..."}
{"op":"subscribe","id":1,"symbols":["ESZ6@CME","BTCUSDT@BINANCE"],"channels":["book","bbo","trades"]}
{"op":"unsubscribe","symbols":["ESZ6@CME"]}
```

| Server message | Meaning |
|---|---|
| `snapshot` | Replace the book with these `bids` and `asks`, each `[price, size, orders]`. Can come at any time |
| `update` | Set the size at these prices; size `"0"` removes the price. `bookSeq` is the previous one plus 1; if not, subscribe again for a fresh snapshot |
| `bbo` | Best bid and ask, sent when they change |
| `trade` | One trade. `trades_dropped` says how many a slow client missed |
| `status` | `state` is `live` or `stale` (with a `reason`), `trading` is the venue's trading status. Do not use a stale book |
| `subscribed`, `unsubscribed`, `error` | Answers to requests, with the request's `id` |

Prices, sizes and nanosecond times are strings, because JSON numbers lose precision in many clients. `orders` is 0 where the venue does not publish it.

A client that cannot keep up gets current snapshots instead of a backlog, and is disconnected if it makes no progress for 10 s. Entitlements (`config/api-entitlements.properties`) are per user, venue, product class and data type, and hold only hashes of tokens (`MDP_API_TOKEN=... mdp-api hash`). Put a TLS-terminating proxy in front before exposing it beyond localhost.

### 7. Benchmark

```bash
mdp-app/build/install/mdp-app/bin/mdp-app benchmark --rate 100000 --seconds 10 --warmup 5
```

## Choosing a deployment

| | All-in-one `ringbuffer` | All-in-one `inline` | Split (gateway / normalizer / consumers) |
|---|---|---|---|
| Hops | decoder → ring → consumer thread | none | gateway → Aeron → normalizer → Aeron → N consumers |
| Median latency (measured, M2) | ~210–250 ns | ~125 ns | ~250 ns per Aeron IPC hop |
| Isolation | slow listener does not block decoding | slow listener blocks socket reads | full process isolation, independent restarts |
| Fan-out | one consumer thread per ring | single | any number of processes / hosts / languages |
| Use when | one strategy process, latency critical | trivial listener, absolute minimum latency | many consumers, colocated gateways, recording |

## Latency profile

Measured on an Apple M2 laptop (4 performance + 4 efficiency cores), macOS, JDK 21 with ZGC, at 100k packets/s. Each run: 1M measured packets after 0.5M warm-up packets. Packets are CME `MDIncrementalRefreshBook46` with one entry, spread over 50 instruments. Every scenario runs the real arbitrator, SBE decoder, normalized encoder, transport and `BookManager`. Values are in nanoseconds, with 42 ns clock resolution (Apple Silicon timebase).

| Path | p50 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|
| inline: receive → listener | **125** | 125 | 375 | 1,959 | 5.9 ms |
| ring buffer: receive → listener | **209–250** | 250–8,127 | 6 µs – 892 µs | 1–29 ms | 8–45 ms |
| ring buffer: receive → committed to ring | 166 | 375 | 1,333 | 12,375 | 4.4 ms |
| Aeron IPC: receive → listener | **250** | 333–417 | 16–174 µs | 0.24–2.4 ms | 2.6–19 ms |
| UDP loopback: receive → listener | 292 | 583 | 17,919 | 156 µs | 34 ms |
| UDP loopback: send → receive (kernel) | **8,043** | 10,839 | 104,767 | 40 ms | 49 ms |
| UDP loopback: send → listener | 8,375 | 12,751 | 137,727 | 40 ms | 49 ms |

- **Throughput:** 3.36M packets/s sustained through the ring-buffer pipeline on one channel, decoder thread unpaced.
- **Allocation:** 0 bytes on hot threads after warm-up, in every scenario (4M packets measured with `ThreadMXBean`).

How to read this:

- **The code path is about 125–300 ns at the median.** That covers arbitration, SBE decode, normalized encode, the hand-off and the book update. It is within the design budget (< 1 µs p50).
- **The kernel dominates.** A UDP receive through the macOS loopback costs about 8 µs median, roughly 30× the code path. On Linux production hardware, kernel bypass (Onload/ef_vi, DPDK) through a new `PacketSource` is the next big lever.
- **The tails come from the environment, not the code.** Ring-buffer p99 ranged from 6 µs to 892 µs across three identical runs, while p50 stayed at 209–250 ns. macOS cannot pin threads or isolate cores, and busy-spinning threads get moved onto efficiency cores or preempted. Inline mode, with only one busy thread, has the tightest tail. The design target (< 5 µs p99) needs a tuned Linux host: `isolcpus`/`nohz_full`, threads pinned with `taskset`, the NIC IRQs moved off those cores, and C-states disabled. That host has not been measured yet.

## Extending

**New packet venue.** Create `mdp-<venue>` with its SBE XML in `src/main/sbe/` (the build generates codecs). Implement `PacketHeaderReader` and `FeedDecoder`, extend `PacketFeedProtocol`, and list the class in `META-INF/services/io.mdp.core.api.FeedProtocol`. Select it with `mdp.protocol=<name>`. The arbitrator, sinks, books, metrics and deployment modes come for free. `InstrumentStateTable` (per-instrument sequencing) and `PacketReplayBuffer` (snapshot plus replay) cover both common recovery styles.

**New session venue** (WebSocket/REST). Implement `FeedProtocol.newChannel` returning a `FeedChannel`, built from `mdp-crypto-core`: `WsConnection` for the stream, `SnapshotFetcher` and `ResyncScheduler` for snapshots, `PriceBook` and `BookEmitter` for the normalized book. `BinanceChannel` is the worked example.

**Consumer logic.** Implement `BookListener` (books with stale state) or `MarketDataListener` (raw normalized flyweights).

**Transport.** Implement `PacketSource`, for example for kernel bypass. `PcapPacketSource` is a compact example.

## Production notes

- **Schemas:** `mdp-cme` and `mdp-euronext` ship *trimmed* schemas for development. Replace them with the official CME `templates_FixBinary.xml` and the Optiq MDG schema, then re-verify against certification PCAPs. Some Optiq template ids and framing in this repo are illustrative (see the schema header comments).
- **Clock:** `mdp.clock=system` (the default on Linux) is comparable across processes. On macOS the default is `offset`, because the realtime clock there has only microsecond resolution.
- **JVM:** see `applicationDefaultJvmArgs` in `mdp-app/build.gradle.kts` (ZGC, pre-touch, bounds checks off, `--add-opens`).
