# StreamSocial: Kafka fault-tolerance demo

A small event-streaming app built to explore how Kafka behaves when brokers fail. A FastAPI
service publishes social-media style events (registrations, posts, likes, comments, shares)
to a replicated Kafka topic, three consumers in one consumer group process them, and a React
dashboard shows cluster health, partition leadership and consumer load, with controls to stop
and restart brokers and watch the cluster recover.

It is a learning and demonstration project, not a production system. See
[Limitations](#limitations) for what it deliberately does not do.

```
 React dashboard ──HTTP──▶ FastAPI backend ──produce (acks=all)──▶ Kafka cluster (3 brokers + ZooKeeper)
   polls every 2–3 s         │  ▲                                    topic: 9 partitions, RF 3, min ISR 2
                             │  └── consume ◀── 3 consumers (one group) ◀┘
                             └── admin API: broker status, partition leaders / ISR
                             └── docker CLI: stop / start broker containers (fault injection, opt-in)
```

## What it demonstrates

- **Replication and durability.** The event topic has replication factor 3 and
  `min.insync.replicas=2`, and the producer uses `acks=all`. A write is acknowledged only
  after at least two replicas have it, so the cluster keeps accepting writes after any single
  broker fails. The consumer-offsets topic is replicated the same way.
- **Leader election.** Stop a broker and the dashboard shows its partitions move to other
  brokers and the in-sync replica lists shrink; restart it and they recover.
- **Keyed partitioning.** Events are keyed by user id, so one user's events stay ordered
  within a partition.
- **Consumer groups.** Three consumers share the partitions of the topic.
- **Verified delivery.** Producer sends wait for the broker acknowledgement and surface
  failures (HTTP 503) instead of silently dropping them.

## Quick start

Prerequisites: Docker, Python 3.10+, Node 18+.

```bash
# 1. Start a 3-broker cluster (ZooKeeper mode)
docker compose -f docker-compose-cluster.yml up -d

# 2. Backend (from backend/)
cd backend
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
ENABLE_FAULT_INJECTION=1 python main.py        # API on http://localhost:8000, docs at /api/docs

# 3. Dashboard (from frontend/, in another terminal)
cd frontend
npm install
npm start                                       # http://localhost:3000
```

Wait until all three brokers are up before starting the backend; the consumer-offsets topic
has replication factor 3 and cannot be created until three brokers are available.

Fault injection (the stop/start/simulate-failure endpoints, which run `docker stop` and
`docker start` on the broker containers) is **off by default**. Set `ENABLE_FAULT_INJECTION=1`
to use the dashboard's controls. The backend also refuses to stop a broker if that would drop
the cluster below `min.insync.replicas`, unless you pass `force=true`.

Generate some traffic:

```bash
cd backend
python generate_events.py --rate 20 --duration 30
```

## API

| Method and path | Purpose |
|---|---|
| `POST /events/user/register` | Publish a registration event (`{"email": ...}`) |
| `POST /events/post/create` | Publish a post (`{"content": ...}`) |
| `POST /events/post/like?post_id=` | Like a known post (404 if unknown) |
| `POST /events/post/comment?post_id=&comment=` | Comment on a known post |
| `POST /events/post/share?post_id=` | Share a known post |
| `GET /events/recent?limit=` | Newest processed events, newest first (1–500) |
| `GET /events/stats` | Cumulative counts since the consumers started |
| `GET /cluster/health`, `/cluster/metadata`, `/cluster/brokers` | Cluster state |
| `GET /partitions/leadership` | Leader, replicas and in-sync replicas per partition |
| `GET /consumers/stats`, `/consumers/load` | Consumer groups and per-consumer load |
| `POST /cluster/broker/{id}/stop`, `/start`, `/cluster/simulate-failure` | Fault injection (opt-in) |

Interactive docs: `http://localhost:8000/api/docs`.

## Failover experiment

`backend/failover_experiment.py` automates the demo: it generates events, kills a broker,
and checks that leader election happens and no acknowledged event is lost.

```bash
cd backend
python failover_experiment.py \
  --bootstrap localhost:9092,localhost:9093,localhost:9094,localhost:9095,localhost:9096 \
  --partitions 15 --replication-factor 3 --min-isr 2 \
  --rate 50 --warmup 10 --after 20
```

It will:

1. create a fresh test topic and record which broker leads each partition;
2. produce events at `--rate` with `acks=all`;
3. after `--warmup` seconds, `docker kill` the container of the broker leading the most
   partitions (override with `--container` or `--broker-id`; use `--signal stop` for a
   graceful `docker stop`);
4. poll topic metadata until every partition has a live leader, and report how long that took
   and which partitions moved;
5. keep producing for `--after` seconds, then restart the broker and wait for all replicas to
   rejoin the in-sync replica set;
6. read the whole topic back and check that every event the cluster acknowledged is present.

It exits 0 only if every partition got a new leader and no acknowledged event was lost, and it
prints a summary (election time, longest gap between acks, events sent/acked/failed, lost and
duplicate counts). `--report path.json` also writes the results as JSON. Duplicates are
possible after producer retries and are reported but not treated as failures.

It finds the container for a broker by reading `KAFKA_BROKER_ID` from `docker inspect`, so
container names do not matter. It needs the `docker` CLI and permission to stop containers.
Numbers depend entirely on your machine and cluster settings; run it yourself rather than
trusting any figure quoted elsewhere.

## Configuration

All settings are environment variables with defaults for the bundled 3-broker cluster.

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BROKERS` | 3 local brokers | `id=host:port=container,...` registry used by the dashboard and fault injection |
| `KAFKA_BOOTSTRAP_SERVERS` | derived from `KAFKA_BROKERS` | Comma-separated bootstrap servers |
| `KAFKA_TOPIC` | `streamsocial-events-clustered` | Event topic |
| `KAFKA_PARTITIONS` / `KAFKA_REPLICATION_FACTOR` / `KAFKA_MIN_ISR` | 9 / 3 / 2 | Topic settings used when the topic is created |
| `KAFKA_CONSUMER_GROUP` | `streamsocial-cluster-consumers` | Consumer group id |
| `KAFKA_AUTO_OFFSET_RESET` | `latest` | Where a new consumer group starts |
| `CONSUMER_COUNT` | 3 | Consumers started by the API process |
| `MAX_RETAINED_EVENTS` | 1000 | Events each consumer keeps in memory |
| `ACK_TIMEOUT_SECONDS` | 10 | How long a send waits for the broker acknowledgement |
| `CORS_ORIGINS` | `http://localhost:3000` | Allowed browser origins |
| `ENABLE_FAULT_INJECTION` | off | Enables the docker-backed fault-injection endpoints |
| `REACT_APP_API_URL` (frontend) | `http://localhost:8000` | Backend URL for the dashboard |

To run with a different number of brokers, set `KAFKA_BROKERS`, for example
`KAFKA_BROKERS="1=localhost:9092=kafka-1,2=localhost:9093=kafka-2,...,5=localhost:9096=kafka-5"`,
and make sure the topic's replication factor does not exceed the number of brokers.

## Tests

```bash
# Backend (no Kafka or Docker needed: the tests use fakes)
cd backend
pip install -r requirements-dev.txt
pytest

# Frontend
cd frontend
npm install
CI=true npm test -- --watchAll=false
```

The unit tests cover configuration parsing, the producer (acknowledgement handling, topic
creation, durability settings), the consumer (bounded state, malformed messages, error
recovery), every API endpoint including the fault-injection guards, the event generator, and
the failover experiment's election, recovery and loss-detection logic against a simulated
cluster. The dashboard components are tested with mocked HTTP.

What the tests do **not** cover: a real Kafka cluster. Running `failover_experiment.py`
against your cluster is the end-to-end check. GitHub Actions runs the unit tests and validates
the Compose files on every push.

## Design notes

- **State is rebuilt from Kafka, not stored.** Consumers keep a bounded in-memory window of
  recent events plus cumulative counters; restarting the API clears them. This keeps the demo
  simple but means `/events/recent` only reflects events consumed since the process started.
- **One process, three consumers.** The consumers run as threads in the API process so the
  dashboard can show per-consumer load. A real deployment would run them separately.
- **The producer waits for each acknowledgement.** That makes failures visible and keeps the
  demo honest, at the cost of throughput. `produce_event(..., wait_for_ack=False)` skips the wait.
- **Ordering with retries.** The producer allows one in-flight request per connection, so a
  retry cannot reorder events within a partition.

## Limitations

- ZooKeeper-based Kafka images (Confluent 7.4); no KRaft mode, TLS, SASL or authentication.
- The fault-injection endpoints shell out to `docker` and have no authentication of their own;
  keep them disabled anywhere the API is reachable by others.
- `kafka-python` is used for simplicity; its producer does not support idempotent writes, so
  retries can create duplicates (the failover experiment reports them).
- Single host: broker "failures" are container stops, not network partitions or disk loss.
- Posts can only be liked, commented on or shared after a consumer has seen them, because the
  post lookup uses the consumers' in-memory window.

## License

MIT, see [LICENSE](LICENSE).
