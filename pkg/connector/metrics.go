// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package connector

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog"
)

// Labels: login is the inbox username a login signs as, number a number's
// session id. Neither grows with traffic.
var (
	metricSessionUp = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "matrix_bridge_session_up",
		Help: "1 while the login's LeadToDeed session works, 0 while it is refused or unreachable.",
	}, []string{"login"})
	metricFeedLastRead = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "matrix_bridge_feed_last_read_timestamp_seconds",
		Help: "When the login last read the inbox's feed. time() minus this is how far behind the bridge may be.",
	}, []string{"login"})
	metricResyncs = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "matrix_bridge_resyncs_total",
		Help: "Rooms reconciled with the inbox because the feed could not be read on (410) or a change could not be looked up.",
	}, []string{"login", "reason"})
	metricMessages = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "matrix_bridge_messages_total",
		Help: "Message changes on the feed, by number and outcome: bridged, filtered (not a bridged conversation), or dropped (could not be looked up; a reconcile follows).",
	}, []string{"number", "outcome"})
	metricRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "matrix_bridge_api_requests_total",
		Help: "Requests to the inbox, by HTTP status (or network for no answer).",
	}, []string{"code"})
	metricRetries = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "matrix_bridge_api_retries_total",
		Help: "Requests to the inbox tried again, by what the failed try got.",
	}, []string{"reason"})
)

func feedRead(login string) {
	metricFeedLastRead.WithLabelValues(login).Set(float64(time.Now().Unix()))
}

func sessionUp(login string, up bool) {
	v := 0.0
	if up {
		v = 1
	}
	metricSessionUp.WithLabelValues(login).Set(v)
}

// serveMetrics listens at once, so a bad address stops the bridge at start.
func serveMetrics(addr string, log zerolog.Logger) error {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("metrics listener: %w", err)
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := srv.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Err(err).Msg("The metrics server stopped")
		}
	}()
	return nil
}
