package generator

import (
	"math/rand/v2"
	"telemetry-platform/internal/telemetry"
	"time"

	"github.com/google/uuid"
)

type Generator struct {
	devices []string
}

func NewGenerator() *Generator {
	return &Generator{
		devices: []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10"},
	}
}

func (gen *Generator) Generate() telemetry.TelemetryEvent {
	return telemetry.TelemetryEvent{
		EventID:     uuid.NewString(),
		DeviceID:    gen.devices[rand.IntN(len(gen.devices))],
		Timestamp:   time.Now(),
		Temperature: 50 + rand.Float64()*50,
		RPM:         (1000 + rand.Int32N(4001)),
	}
}
