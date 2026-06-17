package redpanda

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/omeid/conex"
	"github.com/segmentio/kafka-go"
)

var (
	// Image to use for the box.
	Image = "redpandadata/redpanda:latest"
	// Port used to connect to redpanda.
	Port = "9092"

	// RedpandaUpWaitTime dictates how long we should wait for Redpanda to accept connections.
	RedpandaUpWaitTime = 20 * time.Second
)

func init() {
	conex.Require(func() string { return Image })
}

// Config used to configure the Redpanda box.
type Config struct {
}

// Conn aliases kafka.Conn.
type Conn = kafka.Conn

// Message aliases kafka.Message.
type Message = kafka.Message

// Reader aliases kafka.Reader.
type Reader = kafka.Reader

// Writer aliases kafka.Writer.
type Writer = kafka.Writer

// DialLeader wraps kafka.DialLeader.
func DialLeader(ctx context.Context, network, address, topic string, partition int) (*Conn, error) {
	return kafka.DialLeader(ctx, network, address, topic, partition)
}

// Box returns a list of broker addresses and the container running the Redpanda server.
// It calls t.Fatal on errors.
func Box(t testing.TB, config *Config) ([]string, conex.Container) {
	c := conex.Box(t, &conex.Config{
		Image:      Image,
		Entrypoint: []string{"/bin/sh", "-c"},
		Cmd:        []string{"exec rpk redpanda start --mode dev-container --kafka-addr PLAINTEXT://0.0.0.0:9092 --advertise-kafka-addr PLAINTEXT://$(hostname -i):9092"},
		Expose:     []string{Port},
	})

	conex.Logf(t, "redpanda", "Waiting for Redpanda to accept connections")

	err := c.Wait(Port, RedpandaUpWaitTime)
	if err != nil {
		c.Drop()
		t.Fatal("Redpanda failed to start:", err)
	}

	conex.Logf(t, "redpanda", "Redpanda is now accepting connections")

	addr := fmt.Sprintf("%s:%s", c.Address(), Port)
	brokers := []string{addr}

	return brokers, c
}
