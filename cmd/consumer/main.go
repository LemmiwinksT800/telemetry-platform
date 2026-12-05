package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"telemetry-platform/internal/database"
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

	p := os.Getenv("POSTGRES_PASSWORD")
	dsn := fmt.Sprintf("postgres://postgres:%s@localhost:5432/telemetry", p)
	db, err := database.NewPostgres(syg, dsn)
	if err != nil {
		log.Printf("DB connecting error : %v", err)
		return
	}
	log.Println("Connected to Postgres")
	defer db.Close()
	for {
		msg, e, err := ReadEvent(syg, r)
		if err != nil {
			if syg.Err() != nil {
				return
			}
			log.Printf("Error in read event: %v", err)
			return
		}
		err = SaveEvent(syg, db, e)
		if err != nil {
			log.Printf("Save event to DB error : %v", err)
			return
		}
		err = r.CommitMessages(syg, msg)
		if err != nil {
			log.Printf("Kafka commit message err: %v", err)
			return
		}
		fmt.Printf("Was send event:\n%+v\n", e)
	}

}

func ReadEvent(ctx context.Context, r *kafka.Reader) (kafka.Message, telemetry.TelemetryEvent, error) {
	msg, err := r.FetchMessage(ctx)
	if err != nil {
		return msg, telemetry.TelemetryEvent{}, err
	}
	t, err := ProcessEvent(msg)
	return msg, t, err
}
func ProcessEvent(msg kafka.Message) (telemetry.TelemetryEvent, error) {
	var e telemetry.TelemetryEvent
	err := json.Unmarshal(msg.Value, &e)
	return e, err
}
func SaveEvent(ctx context.Context, db *sql.DB, e telemetry.TelemetryEvent) error {
	_, err := db.ExecContext(ctx, `
	INSERT INTO telemetry_events 
	(event_id, device_id, event_time, temperature, rpm) 
	VALUES ($1, $2, $3, $4, $5)
	ON CONFLICT (event_id) DO NOTHING`,
		e.EventID, e.DeviceID, e.Timestamp, e.Temperature, e.RPM)
	return err
}
