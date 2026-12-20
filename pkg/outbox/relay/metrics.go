package relay

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const poisonAlertThreshold = 10

var (
	relayEventsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "cordis",
			Subsystem: "outbox_relay",
			Name:      "events_total",
			Help:      "Outbox relay events processed by namespace and result.",
		},
		[]string{"namespace", "result"},
	)
	relayScanErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "cordis",
			Subsystem: "outbox_relay",
			Name:      "scan_errors_total",
			Help:      "Outbox relay scan errors by namespace.",
		},
		[]string{"namespace"},
	)
	relayBatchDurationSeconds = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "cordis",
			Subsystem: "outbox_relay",
			Name:      "batch_duration_seconds",
			Help:      "Duration of non-empty outbox relay publish and ack batches.",
			Buckets:   prometheus.DefBuckets,
		},
		[]string{"namespace"},
	)
	relayPoisonEventsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "cordis",
			Subsystem: "outbox_relay",
			Name:      "poison_events_total",
			Help:      "Outbox records that reached repeated publish failure threshold.",
		},
		[]string{"namespace"},
	)
	relayDeadLetteredTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "cordis",
			Subsystem: "outbox_relay",
			Name:      "dead_lettered_total",
			Help:      "Outbox records quarantined to the dead-letter queue after exhausting retries.",
		},
		[]string{"namespace"},
	)
)
