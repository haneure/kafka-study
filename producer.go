package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

type ClickEvent struct {
	UserID string `"json:userId"`
	SessionID string `"json:sessionId"`
	Page string `"json:page"`
	Button string `"json:button"`
	Timestamp string `"json:timestamp"`
}

func main() {
	// This is a placeholder for the main function where you would implement the logic to produce click events to a Kafka topic.
	// For you Docker Compose example from earlier, use one of:
	// localhost:29092, localhost:39092, localhost:49092
	brokers := []string{"localhost:29092", "localhost:39092", "localhost:49092"}
	topic := "user-clicks"

	// Here you would create a Kafka producer, generate click events, and send them to the specified topic.
	writer := &kafka.Writer{
		Addr: kafka.TCP(brokers...),
		Topic: topic,
		Balancer: &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		Async: false,
	}
	defer func() {
		if err := writer.Close(); err != nil {
			log.Fatal("writer close error: %v", err)
		}
	}()

	events := []ClickEvent{
		{
			UserID:    "user-1",
			SessionID: "sess-101",
			Page:      "/home",
			Button:    "login",
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		},
		{
			UserID:    "user-2",
			SessionID: "sess-202",
			Page:      "/pricing",
			Button:    "start-trial",
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		},
		{
			UserID:    "user-1",
			SessionID: "sess-101",
			Page:      "/dashboard",
			Button:    "create-project",
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		},
		{
			UserID:    "user-3",
			SessionID: "sess-103",
			Page:      "/dashboard",
			Button:    "create-project",
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		},
		{
			UserID: "user-4",
			SessionID: "sess-104",
			Page: "/home",
			Button: "signup",
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		},
		{
			UserID: "user-3",
			SessionID: "sess-103",
			Page: "/settings",
			Button: "change-password",
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var messages []kafka.Message
	for _, event := range events {
		value, err := json.Marshal(event)
		if err != nil {
			log.Fatalf("marshal error: %v", err)
		}

		msg := kafka.Message{
			Key: []byte(event.UserID), // important: same userId => same partition
			Value: value,
			Time: time.Now(),
			Headers: []kafka.Header{
				{Key: "eventType", Value: []byte("click")},
			},
		}
		messages = append(messages, msg)
	}

	if err := writer.WriteMessages(ctx, messages...); err != nil {
		log.Fatalf("could not write messages: %v", err)
	}

	fmt.Println("Click events produced successfully")
}
