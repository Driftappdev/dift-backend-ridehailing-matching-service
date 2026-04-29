# Internal Architecture

Layer rules:
- adapter: must exist for `location(redis geo)` / `cache` / `event` and implement related port interfaces.
- handler: orchestration only (`DTO + Mapper + ServicePort`). Avoid direct model import when possible. Do not define handler interfaces.
- service: business logic only (`Domain Model + ServicePort`). Do not import DTO/PB directly.
- domain model: keep clean and framework-agnostic.
- dto: boundary payload only (primitive types, validation, event payloads).
- mapper: conversion layer (`DTO <-> Domain`, optional `PB <-> DTO/Domain`).
- infra/integration: SDK clients only (Redis/EventBus). Wire all dependencies in `cmd/main.go`.

Port rules:
- every boundary (`redis geo` / `cache` / `event`) must have explicit interface ports under `internal/interface/*`.
- adapter implements ports; service implements service ports.
- keep files separated clearly by responsibility (inbound/outbound/interface).

Composition:
- `main.go` wires: `integration -> adapter -> handler -> service`.
