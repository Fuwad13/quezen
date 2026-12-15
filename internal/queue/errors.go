package queue

import (
	"net/http"

	"github.com/Fuwad13/quezen/internal/queuecmd"
)

var errHostLimit = &queuecmd.Error{
	Status: http.StatusConflict,
	Code:   "host_queue_limit",
	Title:  "You host the maximum number of queues",
}
