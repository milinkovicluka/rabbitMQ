package pubsub

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

// SimpleQueueType says whether a queue should survive broker restarts.
type SimpleQueueType int

const (
	SimpleQueueDurable SimpleQueueType = iota
	SimpleQueueTransient
)

// DeadLetterExchange receives messages that consumers reject (NackDiscard).
const DeadLetterExchange = "peril_dlx"

// DeclareAndBind opens a channel, declares a queue, and binds it to the
// exchange with the given routing key.
func DeclareAndBind(
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
) (*amqp.Channel, amqp.Queue, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, amqp.Queue{}, fmt.Errorf("could not create channel: %w", err)
	}

	queue, err := ch.QueueDeclare(
		queueName,
		queueType == SimpleQueueDurable,   // durable
		queueType == SimpleQueueTransient, // autoDelete
		queueType == SimpleQueueTransient, // exclusive
		false,                             // noWait
		amqp.Table{
			"x-dead-letter-exchange": DeadLetterExchange,
		},
	)
	if err != nil {
		ch.Close()
		return nil, amqp.Queue{}, fmt.Errorf("could not declare queue: %w", err)
	}

	if err := ch.QueueBind(queue.Name, key, exchange, false, nil); err != nil {
		ch.Close()
		return nil, amqp.Queue{}, fmt.Errorf("could not bind queue: %w", err)
	}

	return ch, queue, nil
}
