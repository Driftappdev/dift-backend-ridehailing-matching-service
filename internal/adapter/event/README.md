# Event Adapter Flow

Inbound adapters (`internal/adapter/event/inbound`):
- `order_request_consumer_adapter.go`: consume order request event -> handler `HandleOrderRequest`
- `driver_decision_consumer_adapter.go`: consume driver decision event -> handler `HandleDriverDecision`
- `passenger_cancel_consumer_adapter.go`: consume passenger cancel event -> handler `HandlePassengerCancel`

Outbound adapters (`internal/adapter/event/outbound`):
- `legacy_notification_publisher_adapter.go`: publish legacy match notification event
- `order_update_publisher_adapter.go`: publish order update event to order service
- `driver_assignment_publisher_adapter.go`: publish assignment event to driver flow

Design notes:
- Adapter layer maps PB <-> DTO and calls handler/service ports.
- Service layer is not tied to EventBus or protobuf.
