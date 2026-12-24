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

var errNumberingResetBlocked = &queuecmd.Error{
	Status: http.StatusConflict,
	Code:   "numbering_reset_blocked",
	Title:  "People are still in line",
	Detail: "Ticket numbers can restart once nobody is waiting, called or being served.",
}

var errCounterBusy = &queuecmd.Error{
	Status: http.StatusConflict,
	Code:   "counter_busy",
	Title:  "A counter you are removing has tickets called or in service",
	Detail: "Serve, skip or move back the tickets at those counters first.",
}
