package monitoring

import (
	"log"
)

// ConsoleLogger is a minimal implementation of raft.Logger. Phase 8 expands
// this with metrics export; for now it just timestamps and prints, which is
// enough to observe leader election happening correctly.
type ConsoleLogger struct{}

func NewConsoleLogger() *ConsoleLogger {
	return &ConsoleLogger{}
}

func (l *ConsoleLogger) Infof(format string, args ...interface{}) {
	log.Printf("[INFO] "+format, args...)
}

func (l *ConsoleLogger) Warnf(format string, args ...interface{}) {
	log.Printf("[WARN] "+format, args...)
}
