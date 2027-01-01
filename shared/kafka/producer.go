package kafka

import (
	"context"
	"time"

	kafkaGo "github.com/segmentio/kafka-go"
)

type Producer struct {
	writer *kafkaGo.Writer
}

func NewProducer(
	brokers []string,
	topic string,
) *Producer {

	writer := &kafkaGo.Writer{
		Addr:         kafkaGo.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafkaGo.Hash{},
		RequiredAcks: kafkaGo.RequireAll,
		Async:        false,
	}

	return &Producer{
		writer: writer,
	}
}

func (p *Producer) Publish(
	ctx context.Context,
	key string,
	value []byte,
) error {

	return p.writer.WriteMessages(
		ctx,
		kafkaGo.Message{
			Key:   []byte(key),
			Value: value,
			Time:  time.Now(),
		},
	)
}

func (p *Producer) Close() error {
	return p.writer.Close()
}
