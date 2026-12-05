package runtime

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type KafkaPublisher struct{ Client *kgo.Client }

func (p KafkaPublisher) Publish(ctx context.Context, event Event) (PublishResult, error) {
	if p.Client == nil {
		return PublishResult{}, fmt.Errorf("no Kafka client configured")
	}
	record, err := p.Client.ProduceSync(ctx, &kgo.Record{Topic: event.Topic, Key: event.Key, Value: event.Value}).First()
	if errors.Is(err, kerr.MessageTooLarge) {
		// The broker's (or the client's batch) limit is below the service's
		// own size check. The fix is a smaller payload, which the model can
		// act on; the error itself names no hosts.
		return PublishResult{}, payloadErrorf("record of %d bytes is too large for topic %q; send a smaller payload", len(event.Key)+len(event.Value), event.Topic)
	}
	if err != nil {
		return PublishResult{}, err
	}
	return PublishResult{Topic: record.Topic, Partition: record.Partition, Offset: record.Offset, SchemaID: event.SchemaID, Timestamp: record.Timestamp}, nil
}
