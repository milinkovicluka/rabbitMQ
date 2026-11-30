#!/bin/bash
# Helper for the RabbitMQ (with STOMP) Docker container.
# Usage: ./rabbit.sh start|stop|logs

NAME=peril_rabbitmq
IMAGE=rabbitmq-stomp

case "$1" in
start)
	if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
		echo "Building $IMAGE image..."
		docker build -t "$IMAGE" "$(dirname "$0")"
	fi
	if docker ps -a --format '{{.Names}}' | grep -qx "$NAME"; then
		docker start "$NAME"
	else
		docker run -d --name "$NAME" -p 5672:5672 -p 15672:15672 -p 61613:61613 "$IMAGE"
	fi
	;;
stop)
	docker stop "$NAME"
	;;
logs)
	docker logs -f "$NAME"
	;;
*)
	echo "Usage: $0 {start|stop|logs}"
	exit 1
	;;
esac
