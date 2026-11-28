# Deploy PRAHARI on Condense

The Kafka Sandbox has ten PRAHARI topics with two partitions, replication factor one and 30-minute retention. Release 1.0.5 supports both an independently deployed Canvas pipeline and the bundled fallback. Each stateful component runs as one replica.

## Canvas deployment

Use the same repository, `main` branch and root `Dockerfile` for all three Applications. Build and publish each row as its specified type, using the application name and tag `1.0.5`. Supply the existing masked `KAFKA_SASL_PASSWORD` to each custom component. The defaults use the team Sandbox and `prahari` namespace. [Condense Applications](https://docs.zeliot.in/condense/condense-app-getting-started/applications)

| Application or Connector | Publish or choose as | Runtime `PRAHARI_ROLE` | Canvas input | Canvas output |
| --- | --- | --- | --- | --- |
| `prahari-source` | Custom Input Connector | `condense-source` | — | `prahari_raw` |
| `prahari-normalize` | Custom Transform | `condense-normalizer` | `prahari_raw` | `prahari_normalized` |
| Existing `prahari` | Custom Output Connector with HTTP exposure on port `8080` | `condense-core` | `prahari_normalized` | `prahari_http`, if the output field is available |
| `prahari-delivery` | Prebuilt HTTPS Output | — | `prahari_http` | Existing application ingress plus `/ingest/incidents` |

The first two edges carry the actual raw and normalized records. The source consumes scenario commands and publishes dispatch and fuel-card records over the existing Kafka streams. The normalizer continues to own its existing consumer group and checkpoint. The investigation application runs the detectors, publishes decisions and serves the console. Condense draws Canvas edges where the component topic bindings match. [Condense Pipelines](https://docs.zeliot.in/condense/condense-app-getting-started/pipelines)

If the Canvas form asks for the consuming group, use `prahari_normalizer` on the transform and `prahari_geofence` for the investigation application's normalized-input binding. The stages use their existing role groups.

**Upgrade order**

1. Build and publish all three Applications while the current bundled `prahari` is running. Set `PRAHARI_ROLE=condense-core` on the new release of `prahari`.
2. Stop the bundled replica, switch the existing `prahari` connector to `1.0.5`, and deploy `prahari-source` and `prahari-normalize` as one replica each. Preserve the existing Kafka topics and role groups. The new application roles resume the prior role checkpoints.
3. Check the existing ingress `/healthz` for `version: 1.0.5`, `topology: canvas`, and ready `fleetsim` and `normalizer` roles. Open **Scenario lab → Run fuel comparison**, then **View processing path** to see the Kafka topic, partition and offset for each decision.

**Optional native HTTPS delivery**

In **Connectors → Available → HTTPS**, configure an **Output** connector named `prahari-delivery`. Set **Input Topic** to `prahari_http`, **Consumer Group** to `prahari_native_http`, the method to **POST**, and **HTTPS URL** to the existing ingress followed by `/ingest/incidents`. Set `PRAHARI_NATIVE_HTTP_OUT=1` on `prahari`. Run the fuel comparison again. A decision delivered through the native callback shows **Delivered by Condense native HTTPS output** with its Kafka coordinates. Suppressions still come from `prahari_fleet`. If the native connector cannot deliver the Kafka JSON payload, stop it and remove `PRAHARI_NATIVE_HTTP_OUT` to restore bundled delivery in the same three-node Canvas. [Prebuilt HTTPS connector](https://docs.zeliot.in/condense/connectors-in-condense/available-connectors)

`python -m prahari.deploy prepare --canvas --native-http --node-limit 10` generates the bindings without secrets. To use the bundled fallback, stop the standalone source and normalizer and choose `PRAHARI_ROLE=condense`.

## Workspace Application

1. For a first deployment, open **Applications → Create Application**. Select GitHub, repository `cs113062273-bot/Configure-2026-A-Mobility-Hackathon`, branch `main`, name `prahari`, **Output Connector** and release `1.0.5`. Click **Develop Application**.
2. Use the built-in VS Code workspace. The checkout must be under `/home/condense/workspace`. If the IDE already checked out the branch there, use its existing checkout. Otherwise, run this in the Condense VS Code terminal.

   ```bash
   cd /home/condense/workspace
   git clone --branch main --single-branch https://github.com/cs113062273-bot/Configure-2026-A-Mobility-Hackathon.git
   cd Configure-2026-A-Mobility-Hackathon
   ```

3. In **Configure ENVs**, add the masked runtime variable `KAFKA_SASL_PASSWORD`, using the password issued by the Kafka Sandbox. The image defaults to broker `20.219.168.118:9093`, `SASL_PLAINTEXT`, `SCRAM-SHA-512`, and username `prahari`. If the Workspace prepopulates any of those runtime variables, use the matching values from [the environment template](.env.example).
4. Set HTTP exposure to port **8080**. Click **Build Application**, enter image name `prahari` in the Workspace registry and tag `1.0.5`. Use the repository-root `Dockerfile`. Its build installs Python packages from the Tsinghua mirror. Publish promptly since the draft expires after three idle hours.
5. Click **Publish Application**. Under **Connectors → Custom**, choose `prahari` and **Deploy Connector** with **one replica**. If the form requires an input topic, select existing topic `prahari_http`. If it asks for a consumer group for the Application binding, use `prahari_connector`. The Kafka clients use the role-specific groups defined in code. Ensure the masked runtime variable is present on the deployment. Stop the previous replica before starting a replacement so the stateful groups do not rebalance between two copies.
6. Use the connector's HTTPS ingress URL with the trailing slash and append `?source=live`. For a prefixed ingress, `/<uuid>/healthz` reports the running release, gateway readiness and every role's status. [Applications](https://docs.zeliot.in/condense/condense-app-getting-started/applications) · [Connector deployment](https://docs.zeliot.in/condense/condense-app-getting-started/connectors)

### Upgrade the bundled connector to 1.0.5

1. In **Applications**, open the existing `prahari` application and start its edit/new-version workflow. In the VS Code checkout, sync `main` with `git pull --ff-only origin main`.
2. Click **Build Application** with image name `prahari` and tag `1.0.5`. Click **Publish Application** and publish version `1.0.5` as **Output Connector**.
3. In **Pipelines**, open the existing `prahari` connector's configuration, select version `1.0.5` and apply the deployment update. Keep port **8080**, **one replica**, and the existing runtime ENVs and Kafka bindings. Stop the previous replica first if Condense would otherwise overlap the two.
4. Confirm `/healthz` reports version `1.0.5`, bus `kafka`, and all configured roles ready. Open the connector ingress ending in `/?source=live#lab`, select **Run fuel comparison**, and inspect the decision paths of both cases. Each path identifies the Kafka record used for that decision. [Updating a published version](https://docs.zeliot.in/condense/condense-app-getting-started/applications)

## Kafka layout

| Physical Kafka topic | Logical streams |
| --- | --- |
| `prahari_raw` | `raw.telemetry`, `raw.bms`, `raw.events` |
| `prahari_commands` | `raw.fuelcard`, `raw.dispatch`, `ctl.scenario`, `ops.feedback` |
| `prahari_normalized` | `norm.telemetry` |
| `prahari_routed` | `geo.telemetry`, `ice.telemetry`, `ev.telemetry`, `ev.bms`, `evt.stream` |
| `prahari_evidence` | `alerts.safety`, `baseline.alerts`, `sig.refuel`, `sig.fuelrecon`, `risk.scores`, `signals` |
| `prahari_fleet` | `ctl.acks`, `sim.clock`, `state.vehicles`, `incidents`, `incidents.suppressed`, `incidents.narrated`, `pulse` |
| `prahari_http` | `incidents.ui` |
| `prahari_mqtt` | `nudges` |
| `prahari_ops` | `dlq`, `metrics` |
| `prahari_state` | `state.runtime`, `fusion.reliability` |

The Kafka value on a shared topic carries a top-level `_prahari_stream` discriminator. The consumer removes it before handing the JSON to a stage. Producers retain their Kafka keys, preserving order within a keyed physical partition. Each stage uses its own `prahari_` consumer group and reads each required physical topic once. Every consumed message advances its physical partition position, including unrelated logical streams. Input acknowledgement follows successful output delivery.

Unrecognized stream tags are skipped and counted in transport metrics. Recognized inputs still use the existing validation and DLQ. `prahari_normalized`, `prahari_http` and `prahari_mqtt` carry plain application JSON because each has one logical stream.

## Native connectors

Condense draws Canvas edges by matching physical topics. The Application runs the existing Geofence, Split, Alert, Merge, Data Utility, Logger and HTTP input logic with their original filters and timing rules. The Console's Pipeline X-ray displays those logical stages. [Condense pipeline execution model](https://docs.zeliot.in/condense/condense-app-getting-started/pipelines)

- **HTTPS Output** consumes `prahari_http` with group `prahari_native_http` and posts the Kafka JSON to the application's `/ingest/incidents` endpoint. With `PRAHARI_NATIVE_HTTP_OUT=1`, the producer signs the incident reference using a key derived from the runtime `PRAHARI_INGEST_TOKEN` or the configured Kafka secret. The receiver checks the proof and takes the incident fields and broker coordinates from its own Kafka subscription. The proof is removed from console and API responses.
- **MQTT Output** can use `prahari_mqtt` with group `prahari_native_mqtt` where the Workspace catalog supports the required broker configuration, QoS 1 and destination `prahari/{vehicle_id}/nudge`. Set `PRAHARI_NATIVE_MQTT_OUT=1` when the native connector takes over. The bundled MQTT stage also supports `MQTT_HOST` and `MQTT_PORT`. The Console continues to show driver nudges from Kafka when no MQTT broker is configured.
- Stream transformations that produce to shared topics need a PRAHARI adapter to stamp the output stream and keep the expected key. The four bundled HTTP input routes stamp the corresponding stream themselves.

## Checkpoints and replay

Every 30 seconds, stateful roles save their encoded state and the next offsets for the physical partitions they've processed. A checkpoint becomes eligible for restore after Kafka acknowledges its chunks and manifest. Fusion's learned reliability is refreshed separately on the same state topic. The system uses time-based retention. Acknowledged outputs are at-least-once across recovery, with existing application-level incident and feedback deduplication.

An expired checkpoint can only be rebuilt from the Kafka history still retained. An offset outside the retained range causes recovery to fail when a stored checkpoint references it. If the Workspace supplies a genuinely persistent volume, set `PRAHARI_CHECKPOINT_DIR` to its path for an atomic copy of each completed snapshot. A volume preserves stage state across downtime. It cannot recover Kafka records that have expired.

Vehicle replay seeks by Kafka wall time when it has a clock anchor, filters by logical stream, vehicle key and event-time range, then returns retained points. A 30-minute broker retention limits historical queries in wall time. Simulator speed determines how much event time that covers.

## Deployment tooling

Run these commands from `services/`.

```bash
python -m prahari.deploy prepare
python -m prahari.topics --bulk-names
```

`prepare` writes a secret-free worksheet and bulk-create list under `condense/generated/`. The Sandbox service account denied Kafka `CreateTopics`. If provisioning another Sandbox workspace, use **Kafka Topics → Bulk create** and paste the list once. The existing PRAHARI workspace already has the ten topics. Keep the issued password in Condense runtime ENVs.
