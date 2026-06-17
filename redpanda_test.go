package redpanda_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/conex/redpanda"
	"github.com/omeid/conex"
)

func TestMain(m *testing.M) {
	os.Exit(conex.Run(m))
}

func TestRedpanda(t *testing.T) {
	brokers, _ := redpanda.Box(t, nil)

	topic := "test-topic"
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Create a topic
	conn, err := redpanda.DialLeader(ctx, "tcp", brokers[0], topic, 0)
	if err != nil {
		t.Fatal("Failed to dial leader:", err)
	}
	defer func() { _ = conn.Close() }()

	// Write a message
	_, err = conn.WriteMessages(
		redpanda.Message{Value: []byte("hello redpanda")},
	)
	if err != nil {
		t.Fatal("Failed to write message:", err)
	}

	// Read the message back
	err = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}

	msg, err := conn.ReadMessage(1024)
	if err != nil {
		t.Fatal("Failed to read message:", err)
	}

	if string(msg.Value) != "hello redpanda" {
		t.Fatalf("Expected 'hello redpanda', got '%s'", string(msg.Value))
	}
}
