//go:build integration

package kafka_test

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
)

// Helpers of the topic-wait integration test (ADR 0021). The broker is private
// to the test with topic auto-creation DISABLED, and the group coordinator is
// bootstrapped BEFORE the consumers start. Both matter:
//
//   - On an auto-creating broker (the shared kafkatest one) the consumer's own
//     offset/metadata round trips create the topic, so the missing-topic window
//     never exists.
//   - On a fresh cluster the FIRST group join fails for several seconds with
//     "Group Coordinator Not Available" while the internal offsets topic
//     bootstraps; a topic appearing inside that window beats the first
//     SUCCESSFUL join and masks the defect. Bootstrapping the coordinator with a
//     throwaway group makes the consumers' joins succeed immediately, while
//     their topics are still missing: kafka-go's leader then assigns no
//     partitions and, with WatchPartitionChanges off, nothing rebalances when
//     the topic comes into being.

// startBrokerNoAutoCreate starts a broker private to this test with
// auto.create.topics.enable=false.
func startBrokerNoAutoCreate(ctx context.Context, t *testing.T) []string {
	t.Helper()
	container, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.6.1",
		tckafka.WithClusterID(fmt.Sprintf("exception-management-topic-wait-itest-%d", time.Now().UnixNano())),
		testcontainers.WithEnv(map[string]string{"KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false"}),
	)
	if err != nil {
		t.Fatalf("start Kafka container: %v", err)
	}
	t.Cleanup(func() {
		if err := testcontainers.TerminateContainer(container); err != nil {
			t.Errorf("terminate Kafka container: %v", err)
		}
	})
	brokers, err := container.Brokers(ctx)
	if err != nil {
		t.Fatalf("resolve Kafka brokers: %v", err)
	}
	for i, b := range brokers {
		if host, port, err := net.SplitHostPort(b); err == nil && (host == "localhost" || host == "") {
			brokers[i] = net.JoinHostPort("127.0.0.1", port)
		}
	}
	return brokers
}

// createTopic creates a one-partition topic and waits for its leader.
func createTopic(t *testing.T, brokers []string, topic string) {
	t.Helper()
	conn, err := kafkago.Dial("tcp", brokers[0])
	if err != nil {
		t.Fatalf("dial broker: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.CreateTopics(kafkago.TopicConfig{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}); err != nil {
		t.Fatalf("create topic %s: %v", topic, err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if parts, err := conn.ReadPartitions(topic); err == nil && len(parts) == 1 && parts[0].Leader.ID != 0 {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("topic %s never got a leader", topic)
}

func publishOne(ctx context.Context, t *testing.T, brokers []string, topic string, value []byte) {
	t.Helper()
	w := &kafkago.Writer{RequiredAcks: kafkago.RequireOne, Addr: kafkago.TCP(brokers...), Topic: topic}
	defer func() { _ = w.Close() }()
	var err error
	for attempt := 0; attempt < 20; attempt++ {
		if err = w.WriteMessages(ctx, kafkago.Message{Key: []byte("k"), Value: value}); err == nil {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("publish to %s: %v", topic, err)
}

// bootstrapGroupCoordinator joins a throwaway group on a throwaway topic and
// commits one offset, so the cluster's group coordinator is fully up before the
// consumers under test start (see the file comment).
func bootstrapGroupCoordinator(ctx context.Context, t *testing.T, brokers []string) {
	t.Helper()
	topic := fmt.Sprintf("bootstrap.itest-%d", time.Now().UnixNano())
	createTopic(t, brokers, topic)
	publishOne(ctx, t, brokers, topic, []byte("bootstrap"))
	r := kafkago.NewReader(kafkago.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: topic + "-group", StartOffset: kafkago.FirstOffset})
	defer func() { _ = r.Close() }()
	m, err := r.FetchMessage(ctx)
	if err != nil {
		t.Fatalf("bootstrap reader: %v", err)
	}
	if err := r.CommitMessages(ctx, m); err != nil {
		t.Fatalf("bootstrap commit: %v", err)
	}
}
