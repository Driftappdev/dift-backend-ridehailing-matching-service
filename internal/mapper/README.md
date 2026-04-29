# Mapper Folder Guide

`internal/mapper/*` is the only conversion layer between boundaries:

- `mapper/event/*`: PB <-> DTO and DTO <-> Domain event mapping.
- `mapper/grpc/*`: gRPC response mapping to domain models.

Rules:
- Mapper may import DTO, Domain Model, and PB definitions.
- Business logic must stay in service layer, not mapper.
