package routing

const (
	ExchangePerilDirect = "peril_direct"
	ExchangePerilTopic  = "peril_topic"
)

const (
	PauseKey = "pause"
)

type PlayingState struct {
	IsPaused bool
}
