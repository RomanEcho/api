# RomanEcho API

Public REST API for RomanEcho scientific data and pipeline status.

## Overview

The API provides read-only public access to astronomical observations, source measurements, anomaly candidates, and pipeline statistics. Built with Axum and PostgreSQL.

## Endpoints

- `GET /v1/health` — Service health
- `GET /v1/observations` — List observations
- `GET /v1/sources` — List detected sources
- `GET /v1/anomalies` — List anomaly candidates
- `GET /v1/stats` — Pipeline and system statistics

## Development

```bash
cargo build
cargo test
cargo run
```

## License

MIT
