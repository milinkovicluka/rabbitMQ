package main

import (
	"fmt"

	"github.com/milinkovicluka/rabbitMQ/internal/gamelogic"
	"github.com/milinkovicluka/rabbitMQ/internal/pubsub"
	"github.com/milinkovicluka/rabbitMQ/internal/routing"
)

func handlerLogs() func(routing.GameLog) pubsub.AckType {
	return func(gl routing.GameLog) pubsub.AckType {
		defer fmt.Print("> ")
		if err := gamelogic.WriteLog(gl); err != nil {
			fmt.Printf("could not write log: %v\n", err)
			return pubsub.NackRequeue
		}
		return pubsub.Ack
	}
}
