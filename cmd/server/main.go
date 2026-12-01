package main

import (
	"fmt"
	"log"

	"github.com/milinkovicluka/rabbitMQ/internal/gamelogic"
	"github.com/milinkovicluka/rabbitMQ/internal/pubsub"
	"github.com/milinkovicluka/rabbitMQ/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	fmt.Println("Starting Peril server...")
	const connStr = "amqp://guest:guest@localhost:5672/"

	conn, err := amqp.Dial(connStr)
	if err != nil {
		log.Fatalf("could not connect to RabbitMQ: %v", err)
	}
	defer conn.Close()
	fmt.Println("Peril game server connected to RabbitMQ!")

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("could not create channel: %v", err)
	}
	defer ch.Close()

	err = pubsub.SubscribeGob(
		conn,
		routing.ExchangePerilTopic,
		routing.GameLogSlug,
		routing.GameLogSlug+".*",
		pubsub.SimpleQueueDurable,
		handlerLogs(),
	)
	if err != nil {
		log.Fatalf("could not subscribe to game logs: %v", err)
	}

	gamelogic.PrintServerHelp()

	for {
		words := gamelogic.GetInput()
		if words == nil {
			// stdin was closed (e.g. started in the background by
			// multiserver.sh): keep consuming messages until interrupted.
			fmt.Println("No input available; running until interrupted.")
			select {}
		}
		if len(words) == 0 {
			continue
		}

		switch words[0] {
		case "pause":
			fmt.Println("Sending pause message...")
			publishPlayingState(ch, true)
		case "resume":
			fmt.Println("Sending resume message...")
			publishPlayingState(ch, false)
		case "quit":
			fmt.Println("Exiting...")
			return
		default:
			fmt.Println("I don't understand that command.")
		}
	}
}

func publishPlayingState(ch *amqp.Channel, isPaused bool) {
	err := pubsub.PublishJSON(ch, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{
		IsPaused: isPaused,
	})
	if err != nil {
		log.Printf("could not publish playing state: %v", err)
	}
}
