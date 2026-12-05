package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"telemetry-platform/internal/generator"
	"telemetry-platform/internal/telemetry"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	topic := "telemetry"
	broker := "localhost:9092"

	w := &kafka.Writer{
		Addr:     kafka.TCP(broker),
		Topic:    topic,
		Balancer: &kafka.Hash{},
	}
	defer w.Close()

	s, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	gen := generator.NewGenerator()
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			e := gen.Generate()
			err := WriteEvent(s, w, e)
			if err != nil {
				log.Printf("Error in write event %v", err)
			}
		case <-s.Done():
			return
		}
	}

}

func WriteEvent(ctx context.Context, w *kafka.Writer, e telemetry.TelemetryEvent) error {

	ej, err := json.Marshal(e)
	if err != nil {
		return err
	}
	err = w.WriteMessages(ctx,
		kafka.Message{
			Key:   []byte(e.DeviceID),
			Value: ej,
		},
	)
	return err
}
