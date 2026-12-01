package pubsub

import (
	"encoding/json"
	"fmt"
	"log"

	amqp "github.com/rabbitmq/amqp091-go"
)

// AckType tells SubscribeJSON what to do with a message after the handler runs.
type AckType int

const (
	Ack AckType = iota
	NackRequeue
	NackDiscard
)

// SubscribeJSON makes sure the queue exists and is bound, then consumes
// messages from it in the background. Each message body is decoded from
// JSON into T and passed to handler, which decides how it is acknowledged.
func SubscribeJSON[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T) AckType,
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
			switch handler(val) {
			case Ack:
				log.Println("Ack")
				msg.Ack(false)
			case NackRequeue:
				log.Println("NackRequeue")
				msg.Nack(false, true)
			case NackDiscard:
				log.Println("NackDiscard")
				msg.Nack(false, false)
			}
		}
	}()

	return nil
}
