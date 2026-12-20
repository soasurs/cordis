package outbox

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	presenceOutboxEventsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "cordis",
			Subsystem: "presence_outbox",
			Name:      "events_total",
			Help:      "Presence Redis Streams outbox events by result.",
		},
		[]string{"result"},
	)
	presenceOutboxDeadLetteredTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "cordis",
			Subsystem: "presence_outbox",
			Name:      "dead_lettered_total",
			Help:      "Presence outbox records moved to the Redis Streams dead-letter queue.",
		},
	)
)
