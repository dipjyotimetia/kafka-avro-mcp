package runtime

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

func fakeKafka(t *testing.T, options ...kgo.Opt) *kgo.Client {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders.created"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	client, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(cluster.ListenAddrs()...)}, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func TestKafkaPublisherRequiresAClient(t *testing.T) {
	if _, err := (KafkaPublisher{}).Publish(context.Background(), Event{Topic: "t"}); err == nil {
		t.Fatal("Publish() succeeded without a client")
	}
}

func TestKafkaPublisherReportsWhereTheRecordLanded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := fakeKafka(t)
	publisher := KafkaPublisher{Client: client}
	for want := int64(0); want < 2; want++ {
		result, err := publisher.Publish(ctx, Event{Topic: "orders.created", Key: []byte("k"), Value: []byte("v"), SchemaID: 7})
		if err != nil {
			t.Fatalf("Publish() error = %v", err)
		}
		if result.Topic != "orders.created" || result.Partition != 0 || result.Offset != want || result.SchemaID != 7 || result.Timestamp.IsZero() {
			t.Fatalf("Publish() = %+v, want offset %d on partition 0 with schema 7", result, want)
		}
	}
}

// The default size limit exists so that a record that passes the service's
// check also fits a producer and topic left at Kafka's defaults.
func TestDefaultSizeLimitFitsTheDefaultProducerBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	key := []byte("order-1")
	value := bytes.Repeat([]byte{'x'}, DefaultMaxMessageBytes-len(key))
	if _, err := (KafkaPublisher{Client: fakeKafka(t)}).Publish(ctx, Event{Topic: "orders.created", Key: key, Value: value}); err != nil {
		t.Fatalf("a record of exactly DefaultMaxMessageBytes was refused: %v", err)
	}
}

// A record the producer cannot fit is the caller's to shrink, so it must come
// back as a PayloadError rather than an opaque infrastructure failure.
func TestKafkaPublisherReportsOversizeRecordsAsPayloadErrors(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := fakeKafka(t, kgo.ProducerBatchMaxBytes(1024))
	_, err := (KafkaPublisher{Client: client}).Publish(ctx, Event{Topic: "orders.created", Value: bytes.Repeat([]byte{'x'}, 4096)})
	var payload PayloadError
	if !errors.As(err, &payload) {
		t.Fatalf("Publish() error = %v (%T), want a PayloadError", err, err)
	}
}
