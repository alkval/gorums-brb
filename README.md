# gorums-brb

Bracha Byzantine reliable broadcast in Go using Gorums, developed for a UiS
capstone project. The report is maintained separately in Overleaf.

## Build and check

Go 1.27.3 or newer is selected through `go.mod`, as required by Gorums v0.12.0.

```sh
make build
make fix fmt test vet
make lint
go test -race ./...
make bench-linux
```

The executable is `bin/brb`. The Linux build is `bin/brb-linux-amd64`.
See [command usage](cmd/brb/README.md) for the terminal demo and sweep examples.
Run `make generate` after changing the proto file. It builds both generators
from the Gorums and protobuf versions in `go.mod`. Only `protoc` is required
on PATH.

## Protocol and limits

Membership is fixed, with IDs 1 through n and n > 3f. The default fault bound is
`(n-1)/3`, with an explicit `-f` override. A broadcast is identified by its origin
and sequence. PROPOSE, ECHO and READY go to all members, including self. Each
replica handles its own copy directly and sends to every peer through a
bounded per-peer queue, so a slow peer delays only its own messages. A full
queue fails the run explicitly instead of blocking the replica or dropping
messages. Delivery is once per instance and need not follow sequence order.
See the [protocol and system model](docs/Protocol.md) for the threshold reasoning,
properties and implementation limits.

The optional `-ready-digest` variant sends a SHA-256 digest instead of the
value in READY. It adds a collision-resistance assumption and, if all messages
carrying a value to a replica are lost, can leave that replica unable to
deliver; see the [protocol and system model](docs/Protocol.md#ready-digests).

The optional `-optimistic` variant follows OptiBRB's four-phase optimistic path
with rotating committees. It has no recovery or reputation system. It is intended
for fault-free performance comparisons and does not provide BRB liveness or
totality under arbitrary Byzantine faults. See [the variant description](internal/brb/OPTIMISTIC.md).

Votes are counted under the peer ID that Gorums verifies against each replica's
TLS certificate, so a replica cannot vote under another ID. Benchmarks require
`-tls-dir` with that replica's credentials, or an explicit `-plaintext` for a
labelled comparison. `bin/brb -mode=certs` generates a project CA and per-replica
credentials; see [command usage](cmd/brb/README.md#authentication). The security
argument assumes that private keys are not compromised. Failed sends to correct
peers are not repaired.

Each origin has a 1024-sequence receive window and a contiguous delivered prefix.
Old messages are ignored. Messages beyond the window are rejected without storing
them. Local submissions wait when their window is full. Gaps or a replica falling
more than one window behind can stop progress. This is an explicit bound on the
prototype's workload, not an unbounded asynchronous BRB implementation. Values
are limited to 1 MiB. Restart the entire group between runs.

## Layout

- `internal/brb/`: deterministic state machine and Gorums replica.
- `internal/bench/`: measurement, startup coordination and controlled faults.
- `internal/cluster/`: shared membership validation.
- `cmd/brb/`: terminal demo and benchmark modes.
- `proto/brb/v1/`: service definitions and generated bindings.

## Reproducing the report's experiments

All results in the report come from the tag `v1.0-eval`. Build that version and the
Gorums `sweep` tool, create credentials, then run each experiment's command list.
`HOSTS` is a sweep host pattern (for example `node[1-13]`) and `SSH_CONFIG` an SSH
config that reaches those hosts; neither is published here.

### 1. Build

```sh
git checkout v1.0-eval
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o bin/brb-linux-amd64 ./cmd/brb
go build -o bin/brb ./cmd/brb
# sweep from Gorums v0.12.0 (benchkit's go.mod uses a local replace, so build it in a checkout)
git clone --depth 1 --branch v0.12.0 https://github.com/relab/gorums ../gorums-v0.12.0
(cd ../gorums-v0.12.0/benchkit && go build -o "$OLDPWD/bin/sweep" ./cmd/sweep)
```

### 2. Credentials (TLS)

```sh
bin/brb -mode=certs -out creds -peers "$ADDRESSES" -validity 96h
```

`ADDRESSES` lists the replicas as `ip:9000`, comma-separated, in ID order (the certificates contain each replica's IP address). Copy only
`creds/node-<id>/` to `/tmp/brb-node` on replica `<id>` (directory mode 700, files 600),
and keep `creds/ca-key.pem` on the provisioning machine. Before the runs:

```sh
bin/sweep -hosts "$HOSTS" -config "$SSH_CONFIG" -check -port 9000 -remote-dir /tmp
```

### 3. One run

Every run in every experiment is one `sweep` call of this form:

```sh
bin/sweep -hosts "$HOSTS" -config "$SSH_CONFIG" -binary bin/brb-linux-amd64 \
  -benchmarks "$BENCH" -n "$N" -workers "$W" -payload "$P" -duration 30s -reps 1 \
  -rate "$RATE" -trim 1s -verbose -stats-mode exact \
  -extra-args "-mode=bench -tls-dir=/tmp/brb-node $VARIANT_FLAG $FAULT_FLAGS -diag-interval=1s -guard-heap-objects=2147483648 -guard-goroutines=50000" \
  -port 9000 -remote-dir /tmp -fd-limit 0 -outdir results/"$EXPERIMENT" -sweep "$LABEL"
```

| Variant | `BENCH` | `VARIANT_FLAG` |
|---|---|---|
| Bracha | `BrachaLocalDelivery` | (none) |
| Ready digest | `BrachaDigestLocalDelivery` | `-ready-digest` |
| Optimistic | `OptimisticLocalDelivery` | `-optimistic` |

`RATE` is the offered rate per replica in broadcasts/s.

### 4. The three experiments

**Equal load (report Section VIII-A).** All three variants; `N` = 4 and 13; `P` = 256,
4096 and 16384; `W` = `1,2` (both worker counts in one call); five repetitions with rotating variant order; no fault
flags. Rates per replica: n = 4: 400, 200, 80 broadcasts/s; n = 13: 90, 40, 8 broadcasts/s
(for 256 B, 4 KiB and 16 KiB).

**Rising load (report Section VIII-B).** All three variants; `W` = 8; three repetitions;
add `-diag-net` to the extra arguments. Coarse rates per replica, stopping a ladder at
its first Shortfall, Capacity or Resource-stop:

| n | 256 B | 4 KiB | 16 KiB |
|---|---|---|---|
| 4 | 200 400 600 800 1000 1200 1600 2000 | 100 200 300 400 500 600 800 1000 | 40 80 120 160 200 240 320 400 |
| 13 | 45 90 135 180 225 270 360 450 | 20 40 60 80 100 120 160 200 | 4 8 12 16 20 24 32 40 |

Refinement then adds up to three rates between the lowest coarse stop that validation
marks as eligible (Resource-stops and Capacity stops with replica timeouts are not) and
the highest coarse rate below it at which every variant passed in every repetition. A
confirmation phase then repeats every eight-worker Shortfall step with high worker use
with `W` = 16.

**One faulty replica (report Section VIII-C).** Bracha and Ready digest; `P` = 4096;
`W` = 8; three repetitions; rates per replica 200 and 400 (n = 4) and 20 and 40 (n = 13).
The faulty replica is always the last ID, `n` (the fault flags default to the last
replica and enable `-fail-fast` themselves):

| Condition | `FAULT_FLAGS` |
|---|---|
| Control | `-fail-fast -idle-node=$N` |
| Crash | `-fault-kill-after=10s` |
| Wrong-value Echo | `-fault=wrong-echo` |
| Equivocation (lower rate only) | `-fault=equivocate` |

These commands produce the raw logs and results under `results/`. The scripts that
classified each run (Pass, Shortfall, Capacity, Resource-stop or Invalid, as defined in
the report), chose the refinement and confirmation steps, and computed the report's
tables and figures are tied to the cluster used for the report and are not included in
this repository.

### 5. Cleanup

Remove `/tmp/brb-node` from every replica and the local `creds/`, then run the
`sweep -check` command again.

## License

Original code is licensed under [MIT](LICENSE). Dependencies retain their
respective licenses.
