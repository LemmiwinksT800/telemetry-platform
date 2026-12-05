package generator

import (
	"math/rand/v2"
	"strconv"
	"telemetry-platform/internal/telemetry"
	"time"
)

type Generator struct {
	startID int

	devices []string
}

func NewGenerator() *Generator {
	return &Generator{
		startID: 0,
		devices: []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10"},
	}
}

func (gen *Generator) Generate() telemetry.TelemetryEvent {
	gen.startID++
	return telemetry.TelemetryEvent{
		EventID:     strconv.Itoa(gen.startID),
		DeviceID:    gen.devices[rand.IntN(len(gen.devices))],
		Timestamp:   time.Now(),
		Temperature: 50 + rand.Float64()*50,
		RPM:         (1000 + rand.Int32N(4001)),
	}
}
