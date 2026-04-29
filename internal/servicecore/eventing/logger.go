package eventing

import (
	"fmt"

	"dift_backend_go/matching-service/internal/servicecore/queue"

	"go.uber.org/zap"
)

type zapQueueLogger struct {
	logger *zap.Logger
}

func newQueueLogger(logger *zap.Logger) queue.Logger {
	if logger == nil {
		return nil
	}
	return &zapQueueLogger{logger: logger}
}

func (l *zapQueueLogger) Info(msg string, args ...any) {
	l.logger.Info(msg, zap.String("args", fmt.Sprint(args...)))
}

func (l *zapQueueLogger) Warn(msg string, args ...any) {
	l.logger.Warn(msg, zap.String("args", fmt.Sprint(args...)))
}

func (l *zapQueueLogger) Error(msg string, args ...any) {
	l.logger.Error(msg, zap.String("args", fmt.Sprint(args...)))
}
