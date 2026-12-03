package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"telemetry-platform/internal/telemetry"

	"github.com/segmentio/kafka-go"
)

func main() {
	topic := "telemetry"
	broker := "localhost:9092"
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker},
		Topic:   topic,
		GroupID: "telemetry-consumers",
	})
	defer r.Close()
	for {
		msg, err := r.ReadMessage(context.Background())
		if err != nil {
			log.Fatal(err)
		}
		var e telemetry.TelemetryEvent
		err = json.Unmarshal(msg.Value, &e)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("Was send event:\n%+v\n", e)
	}

}
