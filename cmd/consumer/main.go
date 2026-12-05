package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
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

	syg, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	for {
		e, err := ReadEvent(syg, r)
		if err != nil {
			if syg.Err() != nil {
				return
			}
			log.Printf("Error in read event: %v", err)
			continue
		}
		fmt.Printf("Was send event:\n%+v\n", e)
	}

}

func ReadEvent(ctx context.Context, r *kafka.Reader) (telemetry.TelemetryEvent, error) {
	msg, err := r.ReadMessage(ctx)
	if err != nil {
		return telemetry.TelemetryEvent{}, err
	}
	return ProcessEvent(msg)
}
func ProcessEvent(msg kafka.Message) (telemetry.TelemetryEvent, error) {
	var e telemetry.TelemetryEvent
	err := json.Unmarshal(msg.Value, &e)
	return e, err
}
