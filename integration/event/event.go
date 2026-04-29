package event

// MessageHandler is transport-level callback for consumed EventBus messages.
type MessageHandler func(key, value []byte) error
