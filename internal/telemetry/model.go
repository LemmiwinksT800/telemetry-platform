package telemetry

import (
	"time"
)

type TelemetryEvent struct {
	EventID     string    `json:"event_id"`
	DeviceID    string    `json:"device_id"`
	Timestamp   time.Time `json:"timestamp"`
	Temperature float64   `json:"temperature"`
	RPM         int32     `json:"rpm"`
}
