package main

import (
	"context"
	"encoding/json"
	"log"
	"strconv"
	"telemetry-platform/internal/telemetry"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {

	topic := "telemetry"
	broker := "localhost:9092"

	w := &kafka.Writer{
		Addr:  kafka.TCP(broker),
		Topic: topic,
	}
	defer w.Close()

	for i := 0; i < 3; i++ {
		e := telemetry.TelemetryEvent{
			EventID:     strconv.Itoa(i + 1),
			DeviceID:    strconv.Itoa(i + 1),
			Timestamp:   time.Now(),
			Temperature: 36.6,
			RPM:         3600,
		}
		ej, err := json.Marshal(e)
		if err != nil {
			log.Fatal("Json Serializtion Error", err)
		}
		err = w.WriteMessages(context.Background(),
			kafka.Message{
				Key:   []byte(e.DeviceID),
				Value: ej,
			},
		)
		if err != nil {
			log.Fatalf("failed to write messages to topic %s: %v", topic, err)
		}
	}

}
