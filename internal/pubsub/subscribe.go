package pubsub

import (
	"encoding/json"
	"fmt"
	"log"

	amqp "github.com/rabbitmq/amqp091-go"
)

// SubscribeJSON makes sure the queue exists and is bound, then consumes
// messages from it in the background. Each message body is decoded from
// JSON into T and passed to handler, then acknowledged.
func SubscribeJSON[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T),
) error {
	ch, queue, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return err
	}

	deliveries, err := ch.Consume(
		queue.Name,
		"",    // consumer name (auto-generated)
		false, // autoAck
		false, // exclusive
		false, // noLocal
		false, // noWait
		nil,   // args
	)
	if err != nil {
		ch.Close()
		return fmt.Errorf("could not consume messages: %w", err)
	}

	go func() {
		defer ch.Close()
		for msg := range deliveries {
			var val T
			if err := json.Unmarshal(msg.Body, &val); err != nil {
				log.Printf("could not unmarshal message: %v", err)
				msg.Nack(false, false) // drop malformed messages
				continue
			}
			handler(val)
			msg.Ack(false)
		}
	}()

	return nil
}
