package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)

type ClickEvent struct {
	UserID    string `json:"userId"`
	SessionID string `json:"sessionId"`
	Page      string `json:"page"`
	Button    string `json:"button"`
	Timestamp string `json:"timestamp"`
}


func main() {
	brokers := []string{"localhost:29092", "localhost:39092", "localhost:49092"}
	topic := "user-clicks"
	groupID := "analytics-group"

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers,
		GroupID: groupID,
		Topic:   topic,

		MinBytes: 1,
		MaxBytes: 10e6, // 10MB

		StartOffset: kafka.FirstOffset, // Only used if there is no committed offset for the group yet
		MaxWait:    1 * time.Second,
	})
	defer func() {
		if err := reader.Close(); err != nil {
			log.Printf("reader close error: %v", err)
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle graceful shutdown on SIGINT or SIGTERM
	sigch := make(chan os.Signal, 1)
	signal.Notify(sigch, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigch
		fmt.Println("\nReceived shutdown signal, exiting...")
		cancel()
	}()

	fmt.Printf("consumer started. group=%s, topic=%s\n", groupID, topic)

	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Printf("consumer stopped: %v", ctx.Err())
				return
			}
			log.Printf("read message error: %v", err)
			continue
		}

		var event ClickEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			log.Printf("unmarshal error: %v", err)
			continue
		}

		fmt.Printf(
			"[analytics] partition=%d offset=%d key=%s userId=%s page=%s button=%s timestamp=%s\n",
			msg.Partition,
			msg.Offset,
			string(msg.Key),
			event.UserID,
			event.Page,
			event.Button,
			event.Timestamp,
		)
	}
}