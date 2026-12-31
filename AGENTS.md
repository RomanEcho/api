# API Development Guidelines

## Language and Tools

- Rust (latest stable)
- Axum for HTTP
- SQLx for PostgreSQL (compile-time checked queries)
- tokio for async runtime
- serde for serialization
- utoipa for OpenAPI spec generation

## Architecture

- Runs as a Docker container
- Binds to 127.0.0.1:8080 (Caddy reverse proxies from 443)
- Read-only public endpoints under /v1/
- Administrative endpoints separately secured
- CORS configured for romanecho.de only
- Owns the database schema and migrations

## Code Style

- Format with rustfmt
- Lint with clippy (deny warnings)
- No unsafe unless absolutely necessary

## Commits

- English commit messages
- No Co-Authored-By trailers
- Work on feature branches, PR to main
