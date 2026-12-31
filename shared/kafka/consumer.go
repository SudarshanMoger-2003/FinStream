package kafka

import (
	"context"

	kafkaGo "github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader *kafkaGo.Reader
}

func NewConsumer(
	brokers []string,
	topic string,
	groupID string,
) *Consumer {

	reader := kafkaGo.NewReader(
		kafkaGo.ReaderConfig{
			Brokers:  brokers,
			Topic:    topic,
			GroupID:  groupID,
			MinBytes: 1,
			MaxBytes: 10e6,
		},
	)

	return &Consumer{
		reader: reader,
	}
}

func (c *Consumer) Read(
	ctx context.Context,
) (kafkaGo.Message, error) {

	return c.reader.FetchMessage(ctx)
}

func (c *Consumer) Commit(
	ctx context.Context,
	message kafkaGo.Message,
) error {

	return c.reader.CommitMessages(ctx, message)
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
