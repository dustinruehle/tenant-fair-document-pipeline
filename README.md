# Tenant-fair document pipeline on Temporal

A runnable design for a multi-tenant document pipeline on Temporal, built with .NET, PostgreSQL, Azure Event Hubs and Azure Blob storage. An Event Hubs consumer starts one Workflow per document, and Task Queue Fairness, keyed by tenant, stops one tenant's bulk upload from starving the others.

## Where it runs

- **On your machine, for both targets:** the Workers, the Event Hubs consumer and the dashboard (.NET processes), plus the Event Hubs emulator, Azurite and PostgreSQL (Docker containers).
- **Temporal, local target (default):** a self-hosted Temporal Server 1.31.2 on PostgreSQL, in Docker on your machine.
- **Temporal, Cloud target:** one Temporal Cloud Namespace. Before you start, turn Fairness on for the Namespace (its Overview page in the Temporal Cloud UI) and add a Keyword Search Attribute named `tenantId`.

One setting, `TFDP_TARGET`, picks the [target](#targets). Task Queue Priority and Fairness is generally available on Temporal Cloud and on self-hosted Temporal Server 1.31 and later.

You run four scenes from a dashboard. Each one answers a design question with live numbers:

| Question | Scene | What you see |
|---|---|---|
| Do I need tenant queues built outside Temporal? | 1. Bulk upload | No. Events are partitioned by document id. The fairness key on each Workflow keeps small tenants moving. |
| Does storage grow linearly per Activity, or is there a base size? | 2. Storage | A base size per Workflow, plus a small amount per Activity, plus payload bytes. Retention deletes the rows. |
| Does Temporal rerun every step and refetch the payload? | 3. Kill the Worker | No. A new Worker replays Workflow code from history. Completed Activities don't run again. |
| What if Event Hubs delivers an event twice? | 4. Redeliver | The Workflow ID is derived from the document, so redelivery creates no new Workflows. |

![The dashboard during the bulk upload: the FIFO lane on the left, the fair lane on the right](docs/screenshots/scene1-running.png)

## Quick start

You need Docker Desktop (about 4 GB of memory for containers), the .NET 9 SDK and Python 3.

```sh
scripts/up.sh       # containers, schema, Namespaces, build, processes: about 1 minute
scripts/check.sh    # runs all four scenes with assertions: about 7 minutes
```

Open the dashboard at http://127.0.0.1:8470 and the Temporal UI at http://127.0.0.1:38233.

To run against Temporal Cloud instead, see [Targets](#targets).

## Targets

`TFDP_TARGET` picks where the Workflows run. Set it in the environment or in `.env`; the environment wins. The code doesn't change.

| Target | `TFDP_TARGET` | Temporal | Start |
|---|---|---|---|
| Local (default) | `local` | Temporal Server 1.31.2 on PostgreSQL in Docker, three Namespaces | `scripts/up.sh` |
| Temporal Cloud | `cloud` | One Temporal Cloud Namespace, API key over TLS | `TFDP_TARGET=cloud scripts/up.sh` |

For Temporal Cloud, copy `.env.example` to `.env` and set `TFDP_CLOUD_ADDRESS`, `TFDP_CLOUD_NAMESPACE` and `TFDP_CLOUD_API_KEY`. `.env` is gitignored.

To switch, run `up.sh` with the other target: it restarts the processes and keeps the containers. Workers, the consumer, the emulators and the dashboard run on your laptop for both targets.

Each process logs where it connected: host and the first segment of the Namespace, never the key. For example: `Connected to cloud: <region>.<cloud>.api.temporal.io, Namespace <namespace>`.

What differs on Temporal Cloud:

| Topic | Local | Temporal Cloud |
|---|---|---|
| Lanes | Three Namespaces, each with Task Queue `documents` | One Namespace with three Task Queues: `tfdp-fifo`, `tfdp-fair`, `tfdp-storage`. Workflow IDs start with the lane, for example `tfdp-fair/document/{tenant}/{document}`. |
| FIFO lane | Fairness off for the `documents-fifo` Namespace | Starts Workflows without a fairness key, so all its tasks share one default key and run in FIFO order |
| Fair lane | Fairness on for `documents-fair` in dynamic config | Fairness key = tenant. Fairness must be on for the Namespace. If it's off, `check.sh` reports scene 1 as BLOCKED. |
| Search Attribute | `TenantId`, created by `up.sh` | `tenantId`, which must exist in the Namespace. Set another name with `TFDP_TENANT_SEARCH_ATTRIBUTE`. |
| Scene 2 | Bytes per table, database sizes, retention deletes | Event History bytes and events per Workflow from `DescribeWorkflowExecution`. Bytes per table, database sizes and retention deletes are self-hosted only. |
| Scene sizes | 3,000 bulk, 500 storage, 1,200 kill, 1,200 redeliver | 800 bulk (60 s trickle), 200 storage, 300 kill, 300 redeliver |
| Temporal UI | http://127.0.0.1:38233 | Temporal Cloud UI; the dashboard links go to the Namespace, filtered to the lane |

`up.sh` doesn't change any Namespace setting. The Event Hubs consumer skips events published for the other target, so a redelivery on one target never starts Workflows on the other. **Reset demo** on Temporal Cloud terminates only running Workflows on the demo's three Task Queues.

## The four scenes

Press a scene's **Start** button on the dashboard, or call `POST /api/scene/<n>`. Scenes run one at a time.

| Scene | Do | Watch |
|---|---|---|
| 1. Bulk upload | Press **Start** on scene 1. `tenant-big` uploads 3,000 documents at once. Five small tenants send one document every 3 seconds for 2 minutes. Both lanes get every event. Takes about 3.5 minutes. | Small-tenant wait for the first step and time to finish. On the FIFO lane, small tenants wait behind the bulk upload. On the fair lane, they start in under a second and finish in seconds. The dot charts share one scale. |
| 2. Storage | Press **Start** on scene 2. It runs 500 documents in the `documents-retention` Namespace (Retention Period 1 hour) and measures every table before and after. Run it alone. | Bytes per closed Workflow by table, live row bytes, and events per Workflow (5 + 6 per Activity). The retention table shows each batch's rows deleted about 1 hour after close. |
| 3. Kill the Worker | Press **Start** on scene 3. It runs 1,200 documents. At 25% done on the fair lane, it stops the fair-lane Worker with SIGTERM, waits 12 seconds, then starts a new Worker process. | The fair lane shows WORKER OFFLINE while its Workflows wait in the Temporal Service. After the restart, Blob reads equal documents: one read each. The panel shows how many Workflows the new Worker replayed. |
| 4. Redeliver | Press **Start** on scene 4. It runs 1,200 documents. While part of them still run, it deletes the consumer's checkpoints and restarts the consumer, so every event in the hub arrives again. | Redelivered events split into still running (UseExisting returns the same run) and closed (RejectDuplicate). New Workflows: 0. Workflow counts before and after match. |

### What each scene answers

**Fairness without tenant queues.** The consumer starts Workflows in milliseconds, so the backlog moves from Event Hubs into the Task Queue within seconds. There, fairness dispatches each tenant's tasks in turn; the two lanes differ only in `matching.enableFairness`.

**Storage.** On a fresh PostgreSQL database, each Workflow grew storage by about 42 KB, plus 1.6 KB per Activity, plus payload bytes; most of the base is the Visibility row and its indexes (74 in the Server 1.31 schema). With a constant start rate, storage grows for one Retention Period, then levels off as freed space is reused.

**No refetch.** `LoadExtractionInput` reads the 235 KB body once and returns a 1 to 2 KB subset that each extraction pass reuses. A restarted Worker replays Workflow code from history; completed Activities return their recorded results instead of running again.

**Safe redelivery.** The consumer starts each Workflow with ID `document/{tenant}/{document}`, `IdConflictPolicy = UseExisting` and `IdReusePolicy = RejectDuplicate`. It accepts `WorkflowAlreadyStartedException` and checkpoints only after the start succeeds or is a duplicate.

## Architecture

![Your systems and Workers on the left; the Temporal Service and its PostgreSQL database on the right](docs/architecture.svg)

The diagram shows the local target. On Temporal Cloud, the right side is one Temporal Cloud Namespace with three Task Queues, and the left side doesn't change.

1. The upload source writes the document body to Blob storage.
2. It publishes a small event to Event Hubs: partition key = document id, tenant id in the body.
3. The consumer (`EventProcessorClient`, one consumer group per lane) receives the event.
4. It starts one `DocumentWorkflow`, with the tenant as the fairness key, then checkpoints.
5. Workers poll the Task Queue `documents` in their lane's Namespace.
6. `LoadExtractionInput` reads the body once.
7. Activities call the record service, extraction and the search index (simulated with fixed latency).

## Where the design lives in the code

| Part | File |
|---|---|
| Workflow start: ID, conflict and reuse policies, fairness key, `TenantId` search attribute | `src/Pipeline.Core/DocumentStarter.cs` |
| Event Hubs consumer and checkpoints | `src/Pipeline.Ingest/Program.cs` |
| Workflow: 6 steps plus a loop of 3 extraction passes, 9 Activities in all | `src/Pipeline.Core/DocumentWorkflow.cs` |
| Activities, Blob read and the read counter | `src/Pipeline.Core/DocumentActivities.cs` |
| Worker: Activity slots, graceful shutdown, replay counter | `src/Pipeline.Worker/Program.cs`, `src/Pipeline.Core/ReplayCounter.cs` |
| Fairness on for one Namespace; retention jitter | `config/dynamicconfig.yaml` |
| Target switch, lanes per target, client connection | `src/Pipeline.Core/Settings.cs` |
| Upload source, scenes, dashboard API | `src/Pipeline.Dashboard/` |
| Dashboard page | `dashboard/index.html` |

The Workflow start:

```csharp
var options = new WorkflowOptions($"document/{doc.TenantId}/{doc.DocumentId}", "documents")
{
    IdConflictPolicy = WorkflowIdConflictPolicy.UseExisting,
    IdReusePolicy = WorkflowIdReusePolicy.RejectDuplicate,
    Priority = new Priority(fairnessKey: doc.TenantId),
    TypedSearchAttributes = new SearchAttributeCollection.Builder()
        .Set(TenantIdKey, doc.TenantId).ToSearchAttributeCollection(),
};
```

Fairness in dynamic config, scoped to one Namespace:

```yaml
matching.enableFairness:
  - value: true
    constraints:
      namespace: "documents-fair"
```

Activities inherit the Workflow's fairness key, so you set it once at start.

## Lanes and Namespaces

| Namespace | Fairness | Retention Period | Fed by consumer group | Worker process |
|---|---|---|---|---|
| `documents-fifo` | Off (default) | 24 hours | `fifo-lane` on hub `documents` | `worker-fifo`, 8 Activity slots |
| `documents-fair` | On, key = tenant id | 24 hours | `fair-lane` on hub `documents` | `worker-fair`, 8 Activity slots |
| `documents-retention` | Off | 1 hour | `storage-lane` on hub `documents-storage` | `worker-storage`, 64 Activity slots |

Each lane is a Namespace, so the same Workflow ID can exist once per lane.

`documents-retention` uses 1 hour so you can watch retention delete rows during the demo, not as a production setting. 1 hour is the minimum [Retention Period](https://docs.temporal.io/temporal-service/temporal-server#retention-period) for a local Namespace on a self-hosted Temporal Service. A global Namespace, which replicates across clusters, needs at least 1 day, and Temporal Cloud allows 1 to 90 days. In production, set the Retention Period by how long you need closed Workflows for debugging.

## Ports

Everything binds to 127.0.0.1. Containers, the network and the volume are named `tfdp-*`.

| Port | Service |
|---|---|
| 8470 | Dashboard |
| 37233 | Temporal Server frontend (gRPC) |
| 38233 | Temporal UI |
| 56432 | PostgreSQL 16 (user and password `temporal`) |
| 5672 | Event Hubs emulator (AMQP) |
| 5300 | Event Hubs emulator health |
| 10000 to 10002 | Azurite (Blob, Queue, Table) |

## Reset and stop

| Task | Command |
|---|---|
| Clear state between runs | `scripts/reset.sh` or the **Reset demo** button. It terminates running Workflows, clears the demo metrics and deletes document bodies. Closed Workflows stay until their Retention Period ends, and so does the retention table. |
| Stop or start one process | `scripts/proc.sh stop worker-fair`, `scripts/proc.sh start worker-fair`. Names: `worker-fifo`, `worker-fair`, `worker-storage`, `ingest`, `dashboard`. `stop` sends SIGTERM. |
| Stop everything and delete all data | `scripts/down.sh` |
| Start from scratch | `scripts/down.sh && scripts/up.sh` |

## Configuration

To change a default, restart the process with the variable set, for example `TFDP_BULK_DOCS=5000 scripts/proc.sh restart dashboard`. To change one run, pass a size: `POST /api/scene/1?bulk=5000&trickle=180`.

| Variable | Default | Used by |
|---|---|---|
| `TFDP_TARGET` | `local` | Everything: `local` or `cloud` (see [Targets](#targets)) |
| `TFDP_CLOUD_ADDRESS`, `TFDP_CLOUD_NAMESPACE`, `TFDP_CLOUD_API_KEY` | none | Cloud target: where to connect, and the API key |
| `TFDP_TENANT_SEARCH_ATTRIBUTE` | `TenantId` locally, `tenantId` on Cloud | Workflow start: Keyword Search Attribute for the tenant |
| `TFDP_BULK_DOCS` | 3000 (Cloud: 800) | Scene 1: documents in the bulk upload |
| `TFDP_TRICKLE_SECONDS` | 120 (Cloud: 60) | Scene 1: how long small tenants keep sending |
| `TFDP_TRICKLE_EVERY_SECONDS` | 3 | Scene 1: seconds between documents per small tenant |
| `TFDP_STORAGE_DOCS` | 500 (Cloud: 200) | Scene 2: batch size |
| `TFDP_KILL_DOCS` | 1200 (Cloud: 300) | Scene 3: batch size |
| `TFDP_OFFLINE_SECONDS` | 12 | Scene 3: how long the Worker stays stopped |
| `TFDP_REDELIVER_DOCS` | 1200 (Cloud: 300) | Scene 4: batch size |
| `TFDP_LANE_ACTIVITY_SLOTS` | 8 | Workers: Activity slots per lane Worker (restart the Workers) |
| `TFDP_LATENCY_SCALE` | 1.0 | Workers: multiplies every simulated service latency |

## The automated check

`scripts/check.sh` runs the four scenes through the dashboard API and asserts:

- the fair lane's small-tenant p95 wait is at most a third of the FIFO lane's, and small tenants finish sooner;
- bytes per closed Workflow are between 5 KB and 150 KB, and events per Workflow are 5 + 6 per Activity;
- after the Worker restart, Blob reads equal completed documents and no document was read twice;
- after redelivery, both lanes have zero new Workflows and the same Workflow count as before;
- retention deleted an earlier storage batch's rows. Until the first batch is 1 hour old, this check reports PENDING with the time it's due. Run `scripts/check.sh --retention-only` after that time, or `scripts/check.sh --wait-retention` to wait for it.

`scripts/check.sh --quick` uses smaller batches.

On Temporal Cloud, the check differs in three places. Scene 1 reports BLOCKED instead of FAIL when the fair lane doesn't beat the FIFO lane, because that means Fairness is off for the Namespace. Scene 2 checks Event History bytes per Workflow (2 KB to 150 KB) and events per Workflow. Retention is SKIPPED, since it reads the self-hosted database.

## Measured on a laptop

From a fresh `scripts/down.sh && scripts/up.sh`, then `scripts/check.sh`, on an Apple M4 Max laptop with Docker Desktop (14 CPUs, 7.65 GiB). Laptop numbers; they don't predict a production cluster.

| Check | Result |
|---|---|
| Scene 1, small-tenant wait for the first step | FIFO p50 22.0 s, p95 40.6 s. Fair p50 0.2 s, p95 4.9 s. |
| Scene 1, small-tenant time to finish, p50 | FIFO 138.9 s. Fair 2.6 s. |
| Scene 1, duration | 3,200 documents per lane in 212 s |
| Scene 2, disk growth per closed Workflow | 74.4 KB (temporal 18.7 KB, temporal_visibility 55.7 KB); 59 events; live history rows 17.7 KB |
| Scene 3, Blob reads after the Worker restart | 1,200 reads for 1,200 documents, 0 read twice; 877 Workflows replayed by the new Worker |
| Scene 4, redelivery | 5,600 events per lane delivered again (some still running, the rest closed); 0 new Workflows; counts 5,600 before and after |
| Retention | Rows deleted about 1 hour after close (run `scripts/check.sh --retention-only` after the due time) |

On Temporal Cloud, with the Cloud scene sizes and the same laptop running the Workers:

| Check | Result |
|---|---|
| Scene 1 | BLOCKED on a Namespace with Fairness off: both lanes ran in FIFO order (small-tenant wait p95 33.2 s and 37.9 s). Turn Fairness on for the Namespace to see the difference. |
| Scene 2, Event History per closed Workflow | 15.0 KB, 59 events (`DescribeWorkflowExecution`) |
| Scene 3, Blob reads after the Worker restart | 300 reads for 300 documents, 0 read twice; 224 Workflows replayed by the new Worker |
| Scene 4, redelivery | 1,850 events per lane delivered again; 0 new Workflows; counts 1,850 before and after |

The dashboard after all four scenes:

![The dashboard after all four scenes: both lanes done, the storage, Worker restart and redelivery results, and the architecture](docs/screenshots/after-all-scenes.png)

## Troubleshooting

| Symptom | Fix |
|---|---|
| `up.sh` says ports are in use | Another process listens on a demo port. Stop it, or change the port in `docker-compose.yml` and the matching `TFDP_*` variable in `src/Pipeline.Core/Settings.cs`. |
| The Event Hubs emulator logs "Start up probe Unsuccessful" | It retries until Azurite is ready. `up.sh` waits for "Emulator Service is Successfully Up". If it never appears, run `docker logs tfdp-eventhubs`. |
| A lane shows WORKER OFFLINE outside scene 3 | Start it: `scripts/proc.sh start worker-fair` (or `worker-fifo`). Logs are in `.run/logs/`. |
| A scene button is disabled | Another scene is running. Its progress is in the status line. **Reset demo** stops it. |
| Storage numbers look low | Earlier runs left free space that new rows reuse. For fresh-database numbers, run scene 2 first after `scripts/down.sh && scripts/up.sh`. |
| You want a hard crash instead of SIGTERM | `kill -9 $(cat .run/worker-fair.pid)`, then `scripts/proc.sh start worker-fair`. An Activity that was running when the process died retries after its 30 second Start-To-Close Timeout, so a `LoadExtractionInput` caught mid-read can count one extra read. Completed Activities still never run again. |

## Versions

| Component | Version |
|---|---|
| Temporal Server | 1.31.2 (`temporalio/server:1.31.2`, schema from `temporalio/admin-tools:1.31.2`) |
| Temporal UI | 2.50.1 (`temporalio/ui:2.50.1`) |
| PostgreSQL | 16 (`postgres:16`), plugin `postgres12`, SQL Visibility |
| Temporal .NET SDK | `Temporalio` 1.23.0 |
| Azure SDKs | `Azure.Messaging.EventHubs` and `.Processor` 5.12.2, `Azure.Storage.Blobs` 12.30.2 |
| Npgsql | 10.0.3 |
| .NET | 9 |
| Event Hubs emulator | `mcr.microsoft.com/azure-messaging/eventhubs-emulator:latest` |
| Azurite | `mcr.microsoft.com/azure-storage/azurite:latest` |

## Learn more

- Task Queue Priority and Fairness: https://docs.temporal.io/develop/task-queue-priority-fairness
- Fairness pattern: https://docs.temporal.io/design-patterns/fairness
- Workflow ID conflict and reuse policies: https://docs.temporal.io/workflow-execution/workflowid-runid
- Event History and replay: https://docs.temporal.io/workflow-execution/event
