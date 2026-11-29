# PRAHARI

PRAHARI helps fleet dispatchers investigate fuel loss while vehicles are still on the road. It links small losses across stops, filters out fuel-tank slosh on rough roads, and shows the readings and vehicle track behind each decision. Built for Configure 2026 by Hao.

## Try the fuel investigation

Open the [live console](https://app.condense.io/2235d695-9134-4cdc-8147-3d920662ea02/?source=live#lab) and select **Run fuel comparison** in Scenario Lab. Open the fuel-loss case to review its stops, replay the track and record a verdict. **View processing path** follows the input and decision through Kafka.

In a recorded local Kafka run of release 1.0.5, PRAHARI detected **34.0 L** lost across three stops. For the truck on rough roads, it filtered a **23.5 L** raw drop down to **0.3 L** and suppressed the alert. [Recorded Kafka evidence](frontend/src/data/fuel-comparison-canvas.json)

## Condense pipeline

In [Condense Pipelines](https://app.condense.io/pipelines), select the **PRAHARI** workspace. Judges who cannot see it can request workspace access from the event organizers. The [release health endpoint](https://app.condense.io/2235d695-9134-4cdc-8147-3d920662ea02/healthz) reports the topology and stage readiness. [Canvas deployment and topic bindings](services/condense/DEPLOY.md#canvas-deployment)

```mermaid
flowchart LR
    subgraph Condense["Condense workspace"]
        Source["prahari-source<br/>Fleet simulator"]
        Raw[("Kafka: prahari_raw")]
        Commands[("Kafka: prahari_commands")]
        Normalize["prahari-normalize<br/>Validate and normalize"]
        Normalized[("Kafka: prahari_normalized")]
        Core["prahari<br/>Route, investigate and score"]
        Delivery[("Kafka: prahari_http / prahari_fleet")]
        Gateway["Console gateway"]
        Source --> Raw --> Normalize --> Normalized --> Core
        Source -->|Fuel cards and dispatches| Commands --> Core
        Gateway -->|Scenario requests| Commands --> Source
        Core --> Delivery --> Gateway
    end
    Gateway -->|WebSocket and replay| Console["Dispatcher console"]
    Maps["OpenFreeMap / OpenStreetMap"] -->|Basemap| Console
```

The three Condense applications exchange live events over ten managed Kafka topics. A key by vehicle keeps readings in order on each topic partition. The normalizer routes invalid readings to a dead-letter stream. The investigation service compares changes in filtered fuel with stop and refueling events, then publishes incidents and suppressions to the gateway. [Architecture](docs/04-architecture.md) · [Data contract](docs/05-data-contract.md)

## Run locally

Use Node.js 22.12+ and Python 3.11+. The frontend uses React, TypeScript and MapLibre. The Python services use aiohttp and confluent-kafka.

```powershell
npm --prefix frontend ci
npm --prefix frontend run build
cd services
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m prahari.launch --bus tcp --compact
```

On Linux or macOS, use `.venv/bin/python`. Open the [local console](http://127.0.0.1:8080/?source=live#lab) and repeat the fuel comparison. The [seeded fleet generator](services/prahari/fleetsim/) produces GPS and CAN-like data, fuel-card transactions and dispatches.

The local TCP broker needs no credentials. Use `--speed` to set the simulation rate and `--gateway-port` to select the console port. For Condense, set `PRAHARI_ROLE` and the `KAFKA_*` variables for each application. Keep the password in the workspace's masked runtime variables. [Environment template](services/condense/.env.example) · [Run with Apache Kafka locally](docs/07-implementation-and-results.md#local-kafka)

For frontend development, run `npm --prefix frontend run dev`. It starts in fixture mode. Set `VITE_GATEWAY_URL` or pass `?source=live&gateway=http://localhost:8080` to connect to a local gateway.

## Results and next steps

The main challenge was distinguishing persistent loss from transient sensor movement. The simulator exercises repeated siphoning, rough roads and legitimate refueling. The reported results come from synthetic telemetry. The next step is to test against licensed field traces and tune the alert thresholds by vehicle and tank type. [Validation results](docs/product-quality-audit.md)

## Project disclosures

- **Tools and support.** Claude Code and OpenAI Codex assisted with research, code, documentation and test scripts. The team checked the output with regression tests, synthetic scenarios, Kafka runs and browser checks. Condense staff helped resolve account and workspace access.
- **Data and licenses.** Vehicle, fuel-card and dispatch data are synthetic. Map tiles come from OpenFreeMap and route geometry from OpenStreetMap contributors (ODbL), calculated with OSRM. MapLibre GL JS uses BSD-3-Clause. React, React DOM and Zustand use MIT. The fonts Barlow Semi Condensed, Inter, JetBrains Mono, Noto Sans Devanagari and Noto Sans Kannada use SIL OFL 1.1. [Project MIT license](LICENSE)
