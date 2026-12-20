# Operational Runbook

This runbook documents production deployment, monitoring, and incident-response
procedures for the Cordis realtime backend.

## 1. Production Deployment (Helm)

Production manifests live under `deploy/helm/cordis/` and target the container
image built from the root `Dockerfile` (all service binaries under `/app/bin/*`).

```bash
helm upgrade --install cordis ./deploy/helm/cordis \
  --namespace cordis --create-namespace \
  -f ./deploy/helm/cordis/values-production.yaml \
  --set image.tag=<release-sha>
```

Before starting updated workloads, the Helm `pre-install,pre-upgrade` hook Job
(`templates/migration-job.yaml`) executes all five database migrations:
`migrate-authenticator`, `migrate-user`, `migrate-guild`, `migrate-message`,
and `migrate-media`.

Supply sensitive values via `cordis-secrets` (`CORDIS_DATABASE_DSN`,
`CORDIS_ACCESS_TOKEN_SECRET`, `CORDIS_REFRESH_TOKEN_SECRET`,
`CORDIS_CURSOR_SECRET`, `CORDIS_TOTP_ENCRYPTION_KEY`, `CORDIS_VOICE_API_KEY`,
`CORDIS_VOICE_API_SECRET`) and service YAML configs via `config.existingConfigMap`.

## 2. Observability & Alerting

- Prometheus alert rules: `deploy/observability/prometheus-alerts.yaml`
- Grafana overview dashboard: `deploy/observability/grafana-dashboard.json`
- Enable `serviceMonitor.enabled: true` in Helm for Prometheus Operator scraping.

Key SLO alerts:
- `CordisAPIHighErrorRate` / `CordisAPIHighLatencyP99` / `CordisAPIProtectionPanics`
- `CordisOutboxRelayDeadLetters` / `CordisOutboxRelayPoisonEvents` / `CordisOutboxRelayScanErrors`
- `CordisPresenceOutboxDeadLetters`
- `CordisPushDeliveryFailureRate`
- `CordisSessionQueueOverflows` / `CordisGatewayWriteFailures`

## 3. Incident Playbooks

### 3.1 PostgreSQL Outbox DLQ Growth (`*_outbox_dead_letters`)

1. Identify the affected namespace from the alert (`user`, `guild`, or `message`).
2. Inspect quarantined records:
   ```sql
   SELECT outbox_id, stream_key, event_type, attempts, last_error, dead_lettered_at
   FROM <service>_outbox_dead_letters
   ORDER BY dead_lettered_at DESC
   LIMIT 50;
   ```
3. Resolve the root cause (Kafka broker outage, oversized message, ACL error, or
   schema bug).
4. Replay dead letters atomically using `pkg/outbox.ReplayDeadLetters` (or
   re-insert into the active outbox table with `attempts = 0` inside a single
   transaction) and confirm `cordis_outbox_relay_events_total{result="published"}`
   recovers.

### 3.2 Presence Redis Streams Outbox Lag / DLQ

Presence writes reliable events into hash-tagged Redis Streams
(`presence:outbox:{<shard>}`) and quarantines exhausted records into
`presence:outbox:{<shard>}:dlq`.

1. Inspect pending entries and DLQ depth for each shard:
   ```bash
   redis-cli XPENDING presence:outbox:{0} presence-relay
   redis-cli XLEN presence:outbox:{0}:dlq
   redis-cli XRANGE presence:outbox:{0}:dlq - + COUNT 20
   ```
2. After Kafka or network recovery, verify `XAUTOCLAIM` drains pending entries
   and monitor `cordis_presence_outbox_events_total` and
   `cordis_presence_outbox_dead_lettered_total`.
3. During Redis failover, ensure Presence pods reconnect cleanly and verify no
   persistent readiness failures remain.

### 3.3 Session Drain, etcd Lease Expiry, and Reconnect Storms

1. Prefer rolling restarts (`maxUnavailable: 0` or PDB `minAvailable`) so
   Session sends graceful drain frames asking clients to re-IDENTIFY cleanly.
2. Verify etcd cluster quorum and lease health if Dispatcher or Gateway reports
   missing Session nodes.
3. Watch `cordis_gateway_session_streams_active`,
   `cordis_session_gateway_streams_active`, and
   `cordis_session_binding_queue_overflows_total` during reconnect waves.

### 3.4 Kafka Consumer Lag

Check consumer groups:
- Dispatcher: `cordis.dispatcher.{guild,message,user,presence}.v1`
- Mention expander: `cordis.message.mentions.v1`
- Offline push worker: `cordis.message.push.v1`
- Guild profile projector: `cordis.guild.user.profiles.v1`

Scale horizontally up to topic partition count if lag grows steadily. Remember
that poison events in the mention expander and push worker are dropped after
bounded retries rather than stalling a partition indefinitely.

### 3.5 Internal gRPC mTLS Certificate Rotation

All 11 services use `pkg/grpctls` with TLS 1.3 mutual authentication and
mtime-based hot certificate reloading.

1. Update the Kubernetes Secret (`cordis-internal-mtls`) with the new
   `ca.crt`, `tls.crt`, and `tls.key` (keeping the old CA in the trust bundle
   during overlap).
2. Wait for kubelet Secret volume sync; `pkg/grpctls` reloads rotated files
   automatically without restarting pods.
3. Verify handshake and readiness with `grpc-healthcheck`:
   ```bash
   /app/bin/grpc-healthcheck -addr=127.0.0.1:3002 -tls \
     -tls-ca=/etc/cordis/tls/ca.crt \
     -tls-cert=/etc/cordis/tls/tls.crt \
     -tls-key=/etc/cordis/tls/tls.key
   ```

### 3.6 Push (APNs/FCM/VAPID) and Voice SFU Credential Rotation

1. **APNs**: Generate a new `.p8` key in Apple Developer, update `keyId` and
   private key secret, then perform a rolling restart of `message`.
2. **FCM**: Rotate the service account JSON key, update `credentialsFile` /
   `privateKeyPEM`, and roll `message`.
3. **Web Push (VAPID)**: Update the VAPID private key and notify web clients to
   re-subscribe if the public key changes.
4. **Voice SFU (LiveKit-compatible)**: Rotate `CORDIS_VOICE_API_KEY` and
   `CORDIS_VOICE_API_SECRET` on both the SFU cluster and `guild` deployment
   (overlap keys on the SFU during rollout), then roll `guild`.
