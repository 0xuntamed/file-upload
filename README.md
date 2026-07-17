# ByteFlow

ByteFlow is a backpressure-aware stream processing gateway built with Node.js
and TypeScript. It accepts large raw HTTP uploads and newline-delimited JSON over
TCP without loading an entire payload into memory.

The project is deliberately about streams, kernel-facing I/O, failure handling,
and observability—not CRUD.

## What is implemented

- Raw streaming `POST /upload` with a configurable 10 GiB default limit
- Custom byte-limit, metrics, SHA-256, rate-limit, and mock virus-scan transforms
- Optional gzip compression and custom AES-256-GCM encryption stages
- Backpressure-safe `pipeline()` composition and configurable high-water marks
- Local disk and null/benchmark storage sinks
- Atomic `.part` file commit plus cleanup on failure or cancellation
- Live progress/status registry and API cancellation
- Resumable, sequential `Content-Range` uploads
- A worker-thread pool for final resumable-file checksums
- Raw TCP ingestion on port `9000`
- Bounded line parsing, JSON validation, and batched JSONL persistence
- JSON and Prometheus telemetry for HTTP, TCP, memory, event-loop lag, and workers
- A responsive operations dashboard
- Automated tests, a production build, Docker, Prometheus, and Grafana

## Architecture

```mermaid
flowchart LR
  HTTP["HTTP upload"] --> LIMIT["Byte limit"]
  LIMIT --> METRICS["Chunk metrics"]
  METRICS --> SCAN["Mock scan"]
  SCAN --> HASH["SHA-256"]
  HASH --> SINK["Local / null sink"]

  TCP["TCP socket"] --> LINES["Bounded line parser"]
  LINES --> JSON["JSON validator"]
  JSON --> BATCH["Batch writer"]
  BATCH --> JSONL["events.jsonl"]

  RANGE["Content-Range chunks"] --> PART["Resumable .part file"]
  PART --> WORKERS["Checksum worker pool"]
  WORKERS --> COMMIT["Atomic commit"]
```

`stream.pipeline()` carries errors and teardown through the whole chain. When a
writable stream fills its internal buffer, upstream reading pauses until the
writable drains. That is why file size does not determine process memory usage;
the high-water marks and bounded transforms do.

## Step 1: run it locally

Requirements: Node.js 22 or newer.

```powershell
npm.cmd install
npm.cmd run dev
```

Open [http://localhost:3000](http://localhost:3000). The TCP listener starts at
`tcp://127.0.0.1:9000`.

On this Windows machine, `npm.cmd` is used because the PowerShell execution
policy blocks the `npm.ps1` wrapper. It is still the same npm installation.

## Step 2: stream a file

The request body is the file itself—not `multipart/form-data`—so ByteFlow can
pipe the incoming message directly into the processing chain.

```powershell
curl.exe --data-binary '@package-lock.json' `
  -H 'Content-Type: application/json' `
  -H 'X-File-Name: package-lock.json' `
  http://127.0.0.1:3000/upload
```

Useful query parameters:

- `sink=local` stores an atomically committed file in `uploads/`.
- `sink=null` consumes the stream without saving it, useful for benchmarks.
- `rate=65536` limits the pipeline to roughly 64 KiB/s.
- `compress=gzip` compresses bytes after the plaintext checksum stage.
- `encrypt=aes-256-gcm` encrypts the stored bytes after compression.

Encryption requires a stable base64-encoded 32-byte key:

```powershell
$env:BYTEFLOW_ENCRYPTION_KEY = node -e "console.log(require('crypto').randomBytes(32).toString('base64'))"
```

The upload response includes the GCM IV and authentication tag required for
decryption. In a production deployment, keep that metadata in durable storage.

Send `X-Upload-Id` to choose a stable ID. While it is active:

```powershell
curl.exe -X DELETE http://127.0.0.1:3000/uploads/YOUR_UPLOAD_ID
```

The dashboard uses the same API and shows client progress, server buffer
pressure, pause/resume counts, drain events, throughput, and final checksum.

## Step 3: resume across requests

Each chunk must begin at the `nextOffset` returned by the previous response.
ByteFlow rejects gaps, overlaps, total-size changes, and body/range mismatches.

```powershell
curl.exe -X POST --data-binary 'hello ' `
  -H 'Upload-Id: greeting' `
  -H 'X-File-Name: greeting.txt' `
  -H 'Content-Range: bytes 0-5/11' `
  http://127.0.0.1:3000/upload/resumable

curl.exe -X POST --data-binary 'world' `
  -H 'Upload-Id: greeting' `
  -H 'X-File-Name: greeting.txt' `
  -H 'Content-Range: bytes 6-10/11' `
  http://127.0.0.1:3000/upload/resumable
```

The final request temporarily reports `processing`, computes the whole-file
checksum in the worker pool, and then renames the `.resume.part` file.

## Step 4: send TCP events

TCP accepts one JSON object per line. Run the included demo client:

```powershell
node scripts/send-tcp-demo.mjs
```

Events are enriched with a connection ID and receive time, then flushed in
batches of 100 or after 250 ms to `tcp-ingest/events.jsonl`. A malformed line
terminates and counts the connection as rejected.

## Step 5: inspect the system

| Endpoint | Purpose |
| --- | --- |
| `GET /api/health` | Liveness |
| `GET /api` | Endpoint discovery |
| `POST /upload` | Raw streaming upload |
| `GET /uploads` | Standard upload registry |
| `GET /uploads/:id` | Upload progress and pressure |
| `DELETE /uploads/:id` | Cancel an active upload |
| `POST /upload/resumable` | Write a `Content-Range` chunk |
| `GET /resumable/:id` | Resume offset and state |
| `DELETE /resumable/:id` | Remove an idle partial upload |
| `GET /metrics` | Combined JSON telemetry |
| `GET /metrics?format=prometheus` | Prometheus exposition |
| `GET /workers` | Worker-pool saturation |
| `GET /tcp` | TCP ingestion counters |

## Tests and production build

```powershell
npm.cmd run check
npm.cmd test
npm.cmd run build
npm.cmd start
```

The tests cover transform integrity, a signature split across chunk boundaries,
HTTP file commit/checksum, resumable assembly/worker finalization, and real TCP
ingestion.

## Docker, Prometheus, and Grafana

```powershell
docker compose up --build
```

- ByteFlow dashboard: [http://localhost:3000](http://localhost:3000)
- Prometheus: [http://localhost:9090](http://localhost:9090)
- Grafana: [http://localhost:3001](http://localhost:3001), login
  `admin` / `byteflow`

Grafana provisions the Prometheus source and a ByteFlow dashboard automatically.
Change the demo password before exposing this stack outside your machine.

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `HOST` / `PORT` | `127.0.0.1` / `3000` | HTTP listener |
| `TCP_HOST` / `TCP_PORT` | `127.0.0.1` / `9000` | TCP listener |
| `UPLOAD_DIR` | `uploads` | Completed and partial files |
| `TCP_INGEST_DIR` | `tcp-ingest` | JSONL event storage |
| `MAX_UPLOAD_BYTES` | `10737418240` | Maximum final size |
| `UPLOAD_IDLE_TIMEOUT_MS` | `30000` | Idle HTTP/TCP timeout |
| `STREAM_HIGH_WATER_MARK` | `65536` | Pipeline buffer threshold |
| `BYTEFLOW_ENCRYPTION_KEY` | unset | Base64 32-byte AES key |

## Project map

```text
public/                 operations dashboard
src/server.ts           HTTP routing and upload pipeline
src/transforms/         custom Transform streams
src/storage/            pluggable Writable destinations
src/uploads/            standard and resumable state
src/workers/            checksum worker pool
src/tcp/                socket-to-JSONL pipeline
src/metrics/            process and upload telemetry
ops/                    Prometheus and Grafana provisioning
test/                   integration and transform tests
```

## Deliberate limitations

This is a strong single-node reference implementation, not yet a distributed
production deployment. Upload and resumable metadata is currently in memory,
so a process restart loses progress records even though partial files remain.
There is also no authentication, TLS termination, multi-node coordination,
PostgreSQL/Redis metadata, or S3 sink yet.

The next production step is to persist upload sessions in PostgreSQL, coordinate
leases/rate limits with Redis, store bytes in S3-compatible multipart uploads,
and place the HTTP/TCP listeners behind authenticated TLS endpoints.
