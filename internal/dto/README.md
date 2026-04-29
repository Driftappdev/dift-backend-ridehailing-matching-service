# DTO Folder Guide

`internal/dto/*` keeps transport contracts only.

- `dto/event/*`: event ingress DTO used between adapter and handler.

Rules:
- DTO should use primitive fields.
- DTO should avoid importing domain model/service/adapter/repository.
- Proto and validation imports are allowed only when a boundary requires them.
