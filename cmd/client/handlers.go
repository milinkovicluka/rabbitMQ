package main

import (
	"fmt"

	"github.com/milinkovicluka/rabbitMQ/internal/gamelogic"
	"github.com/milinkovicluka/rabbitMQ/internal/routing"
)

func handlerPause(gs *gamelogic.GameState) func(routing.PlayingState) {
	return func(ps routing.PlayingState) {
		defer fmt.Print("> ")
		gs.HandlePause(ps)
	}
}
