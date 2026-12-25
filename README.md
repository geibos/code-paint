# code-paint

![Rust 1.89+](https://img.shields.io/badge/Rust-1.89%2B-fab387?logo=rust&logoColor=white&labelColor=313244)
![macOS on Apple Silicon](https://img.shields.io/badge/macOS-Apple%20Silicon-89b4fa?logo=apple&logoColor=white&labelColor=313244)
![Linux x86_64](https://img.shields.io/badge/Linux-x86__64-a6e3a1?logo=linux&logoColor=white&labelColor=313244)
![GPU: Metal or OpenGL](https://img.shields.io/badge/GPU-Metal%20%7C%20OpenGL-cba6f7?labelColor=313244)
[![easy-peasy-rust](https://img.shields.io/badge/style-easy--peasy-fecc02.svg)](https://github.com/skatromb/easy-peasy-rust)
![Status: archived](https://img.shields.io/badge/status-archived-9399b2?labelColor=313244)

**English** · [Русский](docs/README.ru.md)

> **Archived.** The terminal interface does everything we need: place an image, connect workers and track progress. The source and documentation remain available, but we don't plan to add features or adapt the client to future API changes.

`code-paint` is a terminal client for [Canvas](https://canvas.bandwidthyt.com/) that runs on a single trusted LAN. You choose an image on the coordinator, which distributes work across the network and does some of the computing itself. Only the coordinator talks to Canvas. Workers never receive the source file path or submit pixels to the external service.

## First run without publishing pixels

Clone the repository on each machine:

```sh
git clone https://github.com/geibos/code-paint.git
cd code-paint
```

If you already have a checkout, run `git switch main` and `git pull --ff-only` from its directory. On each machine, build from the repository root:

```sh
just build
```

On the machine with the image, start the coordinator:

```sh
just coordinator --dry-run --node-name studio
```

On the other machines, start the workers:

```sh
just run
```

Start the machines in any order. The coordinator can also work alone. For a single-machine test without LAN discovery, pass `--interface 127.0.0.1`. Wait for calibration to finish on the first run. The node table lists connected machines by unique ID, even if they share a name.

1. Press `i`, enter the path to a PNG or JPEG file and press Enter.
2. Set the width (`w`) or height (`h`). Enter the `X,Y` coordinates (`p`) or choose Auto (`a`).
3. Press Enter to see candidate positions, matching pixel counts and estimated costs. Select a row with `↑`/`↓` and press `s`.

With `--dry-run`, the coordinator uses a local test board. It never falls back to the public Canvas, even if the simulation fails.

## Image queue and protection

Press `m` in settings to change the image mode. The mode determines what happens after a pass. The traversal order is a separate setting: press `r` to choose Progressive, Scanline, Center or Random.

- **Defend** (default) paints the image and sends pixels back to the queue if their colors change. Even when every pixel matches, the job stays active, listens for WebSocket updates and checks snapshots. It needs no price requests or submissions while nothing changes. It waits between repeated corrections to a contested pixel.
- **Once** makes a single pass. It doesn't revisit pixels that someone else repaints. You can retry unresolved pixels manually.
- **Repair** checks the board after each pass and fills in mismatches. After three rounds without improvement, you can still retry manually. Once every pixel matches, the job ends without further protection.

While the coordinator is running, press `o`, `i` or `e` to add another image. Preparing the new image doesn't interrupt the others. Once you confirm, the coordinator accounts for requests already sent, saves the updated list and checks the board.

Initial passes run one at a time. Images already under protection share the same workers and limits and can run concurrently. All images in a collection share a board, event, Live/Dry Run setting and nickname. Overlapping pixels with the same target color count as one task. If two images require different colors at the same coordinates, move the second image.

Press `j` and use the arrow keys to select an image:

- `Space` pauses or resumes that job.
- `t` → `y` retries unresolved pixels in an unfinished Once or Repair job.
- `Delete` → `y` removes the job from the list **without erasing the image from the board**.

On the main screen, `p`, `x` and `r` apply to the whole collection. Protection stops when you exit. After restarting, review the list and confirm that you want to resume. A single job saved by an older version opens in Once mode so it won't start publishing indefinitely.

## Building

The manifest specifies Rust 1.89 as the minimum. We recommend Rust 1.99 with Cargo, `just`, a system compiler and a linker. For `just check`, install rustfmt and Clippy, then run `cargo install easy-peasy-rust --version 1.99.6 --locked`. This preset depends on the toolchain version. Version 1.99.6 uses `cargo easy-peasy --diff` to check compliance. When upgrading, check the preset and toolchain together.

The build includes `protoc` as a dependency and compiles SQLite from source. The first build downloads the dependencies listed in Cargo.lock.

- **Apple Silicon:** Install Xcode Command Line Tools. Rust drives Metal directly. No Swift helper process or separate shader files are needed at runtime.
- **Linux x86_64:** GPU support requires access to a render device, EGL 1.5 with `EGL_MESA_platform_surfaceless`, and OpenGL 4.6 with 64-bit integers and subgroup shuffle operations across at least 32 lanes. CPU-only mode works on a standard Linux system. Pass `--no-gpu` to skip driver initialization. If the GPU self-test fails, the interface shows the reason.

| Command | Purpose |
|---|---|
| `just build` | Build a release binary locally |
| `just release` | Copy the standalone binary for the current OS and architecture to `dist/code-paint` |
| `just run --node-name laptop` | Start a worker with a custom name |
| `just coordinator --name painter` | Start a coordinator that can use the live board |
| `just coordinator --http-version 1.1` | Require HTTP/1.1 for Canvas REST requests |
| `just coordinator --http-version 2` | Require HTTP/2 for Canvas REST requests, with no fallback to HTTP/1.1 |
| `just bench` | Compare CPU, GPU and combined performance on synthetic inputs |
| `just bench --no-gpu --threads 4` | Benchmark the CPU alone with a four-thread limit |
| `just bench-worker` | Benchmark the actual worker with a local queue, without networking, SQLite or submissions |
| `just bench-worker --no-gpu --threads 4` | Run the same worker benchmark with four CPU threads and no GPU |
| `just check` | Check the easy-peasy preset, formatting and strict Clippy lints for all workspace packages and targets on the current OS |
| `just test` | Run workspace tests without contacting the public board |

After `just release`, run `./dist/code-paint --help` or copy the binary to a machine with a compatible OS, architecture and system libraries. The binary accepts `--coordinator`, `--dry-run`, `--benchmark` and `--version` directly. You don't need `just` or Cargo to run it.

## Networking and resources

**Use a trusted LAN only.** Nodes do not pair or authenticate. Anyone on the network can advertise a coordinator and put your workers to use. Do not expose the ports to the internet.

**Update all machines together.** LAN v3 nodes request work themselves. Older versions can't join the cluster. Press `p` on the coordinator, exit with `q`, update each checkout (`git pull --ff-only`) and restart each process with its previous command. Check that `just run --version` reports `LAN v3`. Press `r` on the coordinator to resume the saved pass.

### Discovery and calibration

The client uses mDNS/DNS-SD (`_code-paint._tcp.local.`) for discovery and a bidirectional gRPC stream with Protobuf for communication. Allow local network access and inbound connections to the coordinator through the firewall. If several IPv4 addresses qualify, choose the home network interface or pass `--interface` with **this machine's local address**, not a peer's address. Wi-Fi client isolation and multicast filtering can prevent discovery. A brief gap in mDNS announcements doesn't interrupt a live gRPC stream.

If the GPU passes its checks, calibration selects the fastest measured CPU + GPU combination. The client recalibrates outdated profiles automatically. Use `--threads N` to limit CPU threads, `--no-gpu` to disable the GPU or `c` to recalibrate.

### Work distribution

Each worker, including the coordinator's local worker, requests work for all its free slots. The coordinator takes up to 16 pixels at a time from the shared queue and assigns each batch to one node until the node responds or the coordinator revokes the assignment. Faster nodes free slots more often and receive more batches. Idle devices take priority over topping up another node's reserve.

The plan covers the whole image. The coordinator aims to prepare about two seconds of work at the rate Canvas accepts submissions. When enough pixels remain, it prepares at least one full window per active node: 256 pixels for four devices. The upper bound is 4,096 pixels, including work already assigned. A pass starts without waiting for the pool to fill. When the results queue fills up, the coordinator stops issuing new assignments until space is available.

### HTTP concurrency and protocol selection

A manual Live start or resume allows up to 256 concurrent price requests and 256 concurrent submissions. Automatic recovery preserves the previous limits after an orderly HTTP/2 shutdown. After a failure it starts with 16 price requests and 64 submissions.

Each window can grow independently to 1,024 requests. Growth requires sustained demand and high HTTP slot usage. For pricing, workers must be asking for work while `Ready` is empty. For submissions, verified results must be waiting while slots are busy. If demand persists but the larger window doesn't improve the rate of price responses or confirmed submissions, the coordinator reverts the increase. Errors and low demand can also shrink the window. Requests already in flight continue, so the number of occupied slots can temporarily exceed the new limit. HTTP 429 pauses the entire pass for the period Canvas specifies.

Without `--http-version`, the default is `auto`. In Live mode the coordinator determines the protocol from the response to `GET /api/config` and can fall back to HTTP/1.1. Modes `1.1` and `2` require the selected version. Over HTTP/2, price requests and submissions use separate connections. If one closes, pending requests of that type share a single reconnect. RGB snapshots and the price map load separately. The setting doesn't affect WebSocket or LAN traffic.

With `--local`, `auto` uses HTTP/1.1 and `2` uses HTTP/2 without TLS (h2c), on loopback only. To compare modes, restart the coordinator with a different setting and resume the job.

An orderly HTTP/2 shutdown (`GOAWAY` with `NO_ERROR`) doesn't reduce the limits. If no response arrived, the call still counts as `Fail`. The coordinator can retry a price request, but it must check the board before deciding what to do about a lost POST response. A transport failure reduces only the affected window. A `429` still applies to the entire pass.

In the network panel, `Slots` counts occupied request slots in the client, not open TCP connections. If the server allows fewer concurrent streams, excess requests wait for a stream to become available.

On macOS and Linux, the client reserves 192 file descriptors from the soft open-file limit for LAN traffic and internal operations. It splits the rest equally between GET and POST. Two windows of 1,024 require `ulimit -Sn` of at least 2,240. The client doesn't change OS settings. Configuration and RGB are two sequential steps of a single snapshot, not parallel queues. Network windows don't grow in Dry Run.

### Reading the node and queue panels

In **Nodes**:

- **Slots** counts batches assigned to a node. The four slots include the current batch. A window may be partly empty if prices are missing, the results queue is full, the pass is nearly over or the next batch wouldn't finish before its lease expires.
- **Reserve** estimates how many milliseconds of work remain on the node, including the current batch. It's a forecast, not a lease timeout.
- **Active** is the fraction of time the worker spent computing batches. It doesn't measure system CPU or GPU utilization.
- **H/s** includes both computation and waiting over the last three seconds. The combined graph sums the rates of connected devices.
- `busy` means the node is working on assigned batches, `waiting` means it needs work during a pass, `idle` means no pass is active and `offline` means the connection was lost. Nodes may wait if Canvas responds slowly, limits submissions or the image is nearly complete.

For a waiting node, **Wait for** shows what the coordinator sees as the limiting stage. On a narrow screen, use the arrow keys to select a node in `3 Nodes`.

| Stage | Meaning |
|---|---|
| `pricing` | Prices haven't arrived yet |
| `scheduler` | Pixels are ready and the worker is requesting or receiving work |
| `compute` | All result slots are reserved for work already assigned |
| `verify` | Verification is busy |
| `journal` | The coordinator is saving submission intents |
| `publish` | The submission queue is full |
| `sync` | The coordinator is synchronizing the board |
| `tail` | All remaining pixels are already in progress |

On the coordinator, press `1`, then `z` to expand **Queues**. Each row shows the pixel count and the limit for that stage. **Ready** shows the current preparation target. The number of prepared pixels can temporarily exceed it if the estimated rate falls. **Compute** counts pixels on devices, while **Slots** counts batches. Remote workers show their own reserve and the last reason they received for waiting.

### Board synchronization

In **5 Canvas**, `Reads` counts full snapshot requests during the pass and `Deferred` counts disputed pixels. With a healthy WebSocket, the coordinator refreshes the board in the background every 30 seconds. `Synced · timer: read` means prices, computation and submissions can continue while the board loads. WebSocket changes and confirmed writes received during the read take precedence over the snapshot.

After HTTP 409 or a lost POST response, the coordinator sets aside only the affected pixels. It groups them for up to one second. If only 409 conflicts remain, it starts checking immediately. Canvas returns the entire RGB board, but a selective check compares only the coordinates in that group. Other pixels continue through pricing, computation and submission. Newer WebSocket events take precedence. Rejections received during the download wait for the next snapshot.

A matching color needs no further write. If a pixel still differs after a 409, the coordinator requests a fresh price. The image mode determines how to handle a write whose outcome is uncertain.

At connection time, on `reload`, after stream loss or when the event buffer overflows, the coordinator can no longer trust its copy of the board. It stops new submissions. The stages are `drain` (wait for requests already sent), `read` (download a snapshot), `apply` (compare colors) and `replay` (apply buffered events). Canvas restrictions apply to all images.

### Sleep prevention

Workers ask the OS to prevent idle sleep **for the lifetime of the process**, including on battery, during discovery and while disconnected. Quit the worker with `q` to restore normal sleep behavior. The coordinator requests the same protection during calibration, painting and defense. If the OS denies the request, the client shows a warning and retries. The indicator refers to the local machine.

The display can still turn off. The OS controls lid closure, explicit sleep and critical battery behavior. Linux requires systemd-logind for idle sleep prevention.

## Diagnosing slowdowns

### Compute and progress

Press `2` → `z` to see the distribution of quoted prices in bits over the last 60 seconds, or since the current window began if it's newer.

- `Mean hashes/px` is the expected number of attempts per pixel averaged over actual quotes, not the average number of bits.
- `Mean KiB·hashes/px` also accounts for the memory each request requires.
- `Expected` estimates throughput from the observed price mix and the active processing capacity of connected workers. It uses calibration until measurements are available. It isn't an API limit.
- `Confirmed` counts successful POSTs per second over the window.
- `Net` measures the change in matching pixels per second, including other users' edits and corrections from board checks.
- `Eff` is `Net` divided by `Expected`. A value of `+0.75` means 75%. It can be negative or greater than one. When defending a complete image, `Net` can be zero even with successful POSTs.

A pause, job change or loss of synchronization starts a new measurement window. `--` means there's not enough data for an estimate.

Press `1` → `z` and look at `Pass OK` at the bottom of **Job**. It breaks down confirmed POSTs in the current pass. `Initial` (`I`) counts the initial pass, and `Rework` (`R`) counts automatic repairs and defense. Restoring the same pixel three times counts as three `Rework` confirmations. Matches found in a snapshot don't count as submissions. Automatic recovery preserves the counters. A manual start or resume resets them. `Unpriced I:… R:…` shows the queues before pricing, excluding requests already in flight.

### Event log

Press `6` → `z` to inspect the starting limits and each change. For example, `GET price slots 128→64 · transport · timeout` indicates that a timeout reduced the pricing window.

| Event | Meaning |
|---|---|
| `saturated` | Testing a larger window |
| `probe gain below 10%` | Reverting an increase that didn't improve throughput enough |
| `low demand` | Low utilization |
| `too few completions` | Too few responses in 20 seconds |
| `downstream POST` | A submission rejection affected the pricing window |

To investigate a slowdown, open `6` → `z` and use `PgUp`/`PgDn` to browse recent drops and the events that coincided with them. For example, `POST 256/256 quiet 1000ms` means all slots were busy at the time of the sample and the coordinator had seen no completed POSTs for about a second. The timer uses dashboard frames and resets when the window is empty.

Compare the log with `4` → `z`. The log includes HTTP status codes for rejections. A `429` is an explicit Canvas rate limit. A `Fail` without a status means the request produced no usable response. Check `Last` for the failure type. A slowdown alone doesn't prove rate limiting.

`Sync start` identifies the reason and kind of board check. A `background` check lets the pipeline continue. A `barrier` blocks submissions. The closing event shows the outcome and duration in milliseconds. Connection, disconnection and synchronization events use UTC (`Z`). After a job starts, `+Ns` uses the same timeline as `Recent drops`.

To inspect a machine's RTT, press `3`, select a node with the arrow keys and press `z`. The graph shows up to 60 recent Ping/Pong measurements in milliseconds. A `×` marks a lost connection, not zero latency.

### Recovery from transient errors

After a temporary price request failure, the coordinator retries that pixel once after at least half a second. Other pixels continue. If a background configuration or RGB read fails while the WebSocket remains healthy, the coordinator keeps the queues and retries the check after 1, 2, 4, 8 and 16 seconds, then every 30 seconds. It won't resubmit disputed pixels before a successful check. Stream loss, `reload` and server restrictions still stop submissions.

### Network and storage

Press `4` → `z` on the coordinator. Use the up and down arrows or `PgUp` and `PgDn` to switch pages. A terminal at least 36 rows high shows all statistics at once. Press `4` → `z` → `↑` to see the requested protocol, the last response version for each operation and the causes of `Fail` outcomes.

**Network** separates price requests (`GET price`), submissions (`POST`), configuration (`GET config`) and board reads (`GET RGB`). Statistics cover the current pass. Dry Run measures local operations rather than network calls.

- `Slots` counts occupied request slots, not TCP connections. `req/s` counts completions per second over the last interval.
- `Price stall` measures the fraction of time the pricing window was full and prepared work ran short while workers and downstream queues had room for more.
- `POST stall` measures the fraction of time at least 80% of submission slots were reserved and more verified results were waiting. Reservations include submissions whose intents SQLite is still recording. Slow responses extend the period used to decide whether to grow the window.
- `Service` measures milliseconds from starting a request through receiving and parsing its response, including connection setup. `Start` measures time from enqueueing to starting the request. `Delivery` measures time from completion to processing by the coordinator. Don't add percentiles from different stages.
- `Outcomes` groups rejections by status code. `Fail` means there was no usable response, for example after a timeout or parsing error. `Base` and `Other` count quotes that matched or differed from the known base price. A new price in a 409 response is diagnostic only. The coordinator requests current terms before retrying.
- `LAN` measures Ping/Pong round trips, including transport work at both ends. The panel separately shows local event delivery time and coordinator handling time, including any work assignments the event triggered. It doesn't subtract either interval from RTT.
- `SQLite` shows progress batch sizes, transaction and error counts, the wait before a write starts, write time including commit and the delay before the coordinator handles the result. The `Journal` queue alone doesn't measure disk speed.
- `Idle` counts time in the last 60 seconds of wall-clock history when the pass was active and at least one connected worker had no assignments. Simultaneous waits count once. The reason identifies the limiting stage on the coordinator, not GPU utilization. Pauses don't count as active time. `--` means no measurements are available.

### Worker benchmark

`just bench-worker` feeds synthetic jobs directly to the worker. Compare a single pixel, a batch of 16 and a window of four such batches. `occupied` measures worker activity, not system GPU utilization. Time spent waiting for the driver includes useful GPU computation. CPU work can overlap with it. `CPU join tail` shows how long the worker waited for the CPU after the calling thread finished its own work. Use the same mode, power conditions and background load when comparing machines.

## Terminal controls

The Catppuccin Mocha theme works best in a True Color terminal. The compute and accepted-pixel graphs span the panel width. The newest samples appear on the right, with the start of the one-minute window on the left.

| Keys | Action |
|---|---|
| `?`, `q`, Ctrl+C | Show help, quit, or quit from any mode, respectively |
| `1`…`6`, Tab, Shift+Tab | Focus a panel |
| `z` or Enter, `h`, `a` | Expand the selected panel, hide it, or show all panels |
| `↑` / `↓` | Navigate node and log rows |
| `o`, `i`, `e` | Open the file browser, enter a path, or edit job settings |
| `n`, `d` | Set a nickname or switch between Dry Run and Live before starting |
| `r` in settings | Change traversal order: progressive, scanline, center, random |
| `p`, `x`, `r` on the main screen | Pause, stop and save, or resume the collection |
| `t`, `f` | Retry unresolved pixels or finish and delete the saved job |
| `m` in settings | Choose Defend, Once or Repair |
| `j` | List images, or switch to worker mode if coordinators conflict |

Lanczos resizing preserves aspect ratio. The client skips fully transparent pixels. For partially transparent pixels, it fixes the blend with the background when you choose a position. Auto suggests several candidates without guaranteeing the cheapest possible placement. Costs reflect matches and surcharges at the time of the snapshot. Prices can change during a pass.

For Live mode, set a nickname with `--name` or `n`. Use 1–16 Latin letters, digits, spaces or the characters `_ . -`. Changing the nickname doesn't affect a job already underway. Check the mode, destination, coordinates and dimensions before submitting. Press `y` to confirm, or Enter or Esc to cancel. `--yes` skips only the first final confirmation after you explicitly start a job. It doesn't start painting when you open the program.

**Progress** shows how much of the pass is complete. **On board** shows the current match, including other users' work. Someone can change a pixel after a successful response. **Compute** measures hashes per second. **Capacity** estimates throughput at the current base price. **Accepted** counts confirmed writes. In Dry Run the local receiver supplies these figures. Don't compare its acceptance rate directly with the public board's.

## Resuming a job

The coordinator stores the current collection and final target colors locally. Restart it with the same state directory and destination, press `r`, review the images, coordinates and modes, then confirm. Use `--state-dir PATH` or `CODE_PAINT_STATE` for a custom directory. Each process needs its own directory. If the event or board dimensions change, choose a new placement. You can't cancel a request that has already gone out.

There is no automatic leader election. If the coordinator disappears, workers stop expired work and look for a coordinator. If two coordinators are present, stop one or switch it to worker mode. Resume manually. For long sessions over SSH, run the coordinator in `tmux`. The image file must be on the coordinator's machine.

## Out of scope

The [original design](docs/superpowers/specs/2026-12-20-code-paint-design.md) (in Russian) discussed a web interface, placement search within a selected region, job history and power profiles. The archived version doesn't include these features or manual queue priorities. You choose the coordinator manually, and the cluster runs on a trusted LAN. There is no background service or automatic updater.

## Monitoring the coordinator over SSH

`just coordinator` starts a read-only HTTP API on `127.0.0.1:9867`. Change the port with `--observe-port 9868` or disable it with `--observe-port 0`. Local processes on the server can access it. **Do not expose this port on the LAN or through a proxy.** From another machine, open a tunnel:

```sh
ssh -NT -L 127.0.0.1:19867:127.0.0.1:9867 user@server
```

In another terminal:

```sh
curl -fsS http://127.0.0.1:19867/v1/metrics | jq
curl -fsS http://127.0.0.1:19867/v1/logs | jq
curl -fsS 'http://127.0.0.1:19867/v1/requests?problems=true&limit=30' | jq
```

All endpoints return JSON.

| Endpoint | Contents |
|---|---|
| `/v1/snapshot` | All dashboard panels, including nodes, RTT, queues, images and progress |
| `/v1/metrics` | Current measurements |
| `/v1/history?limit=60` | Up to 600 snapshots at one-second intervals |
| `/v1/logs` | Status, event log and recent drops in throughput |
| `/v1/requests` | The last 100 completed painting REST calls by default, up to 4,096, with timings and HTTP status or failure type |

Set `problems=true` to read a separate history of the last 4,096 failures and rejections. Successful calls never displace these records. `dropped` counts records skipped because a reader was accessing that log at the same time. The aggregate counters are unaffected.

The process keeps history in memory, oldest first. `at_ms` is Unix time in milliseconds and `generation` distinguishes passes. Restarting the coordinator clears the history. The API doesn't expose request or response bodies, images or nonces. It accepts no control commands.

## Local HTTP simulator

To exercise the real HTTP and WebSocket paths against a local server instead of using the built-in Dry Run, start `just simulator 127.0.0.1:8787`. In another terminal, run `just coordinator --local http://127.0.0.1:8787 --name demo`. Both `--local` and `--simulator` accept only loopback addresses. Never send test requests to the public site.

Use `POST /sim` to control the simulator. For example, `{"status":429}` rejects the next submission, `{"drop_after_accept":true}` drops the response after recording the write, and `{"reload":true}` triggers a fresh synchronization.

To test network delays separately, set these fields in the JSON body of `POST /sim`: `pricing_delay_ms` for price requests, `delay_ms` for submissions or `board_delay_ms` for delivery of an RGB snapshot the server has already captured. Delays persist until changed. For example, `{"board_delay_ms":3000,"status":409}` delays snapshot delivery by three seconds and rejects the next submission with 409. Set a delay to zero to disable it.
