package helm_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

var expectedRuntimeServices = []string{
	"api",
	"gateway",
	"authenticator",
	"user",
	"guild",
	"message",
	"media",
	"mailer",
	"presence",
	"session",
	"dispatcher",
	"user-relay",
	"guild-relay",
	"message-relay",
}

var expectedMigrations = []string{
	"authenticator",
	"user",
	"guild",
	"message",
	"media",
}

var knownMetricSubstrings = []string{
	"connect_server_requests_code_total",
	"connect_server_requests_duration_ms_bucket",
	"cordis_api_protection_panic_total",
	"cordis_outbox_relay_events_total",
	"cordis_outbox_relay_dead_lettered_total",
	"cordis_outbox_relay_poison_events_total",
	"cordis_outbox_relay_scan_errors_total",
	"cordis_presence_outbox_events_total",
	"cordis_presence_outbox_dead_lettered_total",
	"cordis_push_deliveries_total",
	"cordis_push_tokens_pruned_total",
	"cordis_session_gateway_streams_active",
	"cordis_session_binding_queue_overflows_total",
	"cordis_gateway_session_streams_active",
	"cordis_gateway_websocket_write_failures_total",
	"cordis_rate_limit_decisions_total",
}

func TestHelmChartManifestsValid(t *testing.T) {
	chartRaw, err := os.ReadFile(filepath.Join("cordis", "Chart.yaml"))
	require.NoError(t, err)
	var chart struct {
		APIVersion string `yaml:"apiVersion"`
		Name       string `yaml:"name"`
		Type       string `yaml:"type"`
		Version    string `yaml:"version"`
	}
	require.NoError(t, yaml.Unmarshal(chartRaw, &chart))
	require.Equal(t, "v2", chart.APIVersion)
	require.Equal(t, "cordis", chart.Name)
	require.Equal(t, "application", chart.Type)
	require.NotEmpty(t, chart.Version)

	valuesRaw, err := os.ReadFile(filepath.Join("cordis", "values.yaml"))
	require.NoError(t, err)
	var values struct {
		Migrations struct {
			Enabled  bool     `yaml:"enabled"`
			Services []string `yaml:"services"`
		} `yaml:"migrations"`
		Services map[string]struct {
			Enabled     bool   `yaml:"enabled"`
			Binary      string `yaml:"binary"`
			Port        int    `yaml:"port"`
			MetricsPort int    `yaml:"metricsPort"`
		} `yaml:"services"`
	}
	require.NoError(t, yaml.Unmarshal(valuesRaw, &values))
	require.True(t, values.Migrations.Enabled)
	require.ElementsMatch(t, expectedMigrations, values.Migrations.Services)

	for _, name := range expectedRuntimeServices {
		svc, ok := values.Services[name]
		require.True(t, ok, "missing service %s in values.yaml", name)
		require.True(t, svc.Enabled)
		require.Equal(t, "/app/bin/"+name, svc.Binary)
		require.Positive(t, svc.Port, "service %s port must be positive", name)
		require.Positive(t, svc.MetricsPort, "service %s metricsPort must be positive", name)
	}

	prodRaw, err := os.ReadFile(filepath.Join("cordis", "values-production.yaml"))
	require.NoError(t, err)
	var prod struct {
		MTLS struct {
			Enabled bool `yaml:"enabled"`
		} `yaml:"mtls"`
		ServiceMonitor struct {
			Enabled bool `yaml:"enabled"`
		} `yaml:"serviceMonitor"`
	}
	require.NoError(t, yaml.Unmarshal(prodRaw, &prod))
	require.True(t, prod.MTLS.Enabled)
	require.True(t, prod.ServiceMonitor.Enabled)
}

func TestObservabilityAlertsAndDashboardValid(t *testing.T) {
	alertRaw, err := os.ReadFile(filepath.Join("..", "observability", "prometheus-alerts.yaml"))
	require.NoError(t, err)
	var rule struct {
		APIVersion string `yaml:"apiVersion"`
		Kind       string `yaml:"kind"`
		Spec       struct {
			Groups []struct {
				Name  string `yaml:"name"`
				Rules []struct {
					Alert  string            `yaml:"alert"`
					Expr   string            `yaml:"expr"`
					Labels map[string]string `yaml:"labels"`
				} `yaml:"rules"`
			} `yaml:"groups"`
		} `yaml:"spec"`
	}
	require.NoError(t, yaml.Unmarshal(alertRaw, &rule))
	require.Equal(t, "PrometheusRule", rule.Kind)
	require.NotEmpty(t, rule.Spec.Groups)

	totalRules := 0
	for _, group := range rule.Spec.Groups {
		require.NotEmpty(t, group.Name)
		require.NotEmpty(t, group.Rules)
		for _, r := range group.Rules {
			totalRules++
			require.NotEmpty(t, r.Alert)
			require.NotEmpty(t, r.Labels["severity"])
			require.True(t, containsKnownMetric(r.Expr), "alert %s expr does not reference a known Cordis metric: %s", r.Alert, r.Expr)
		}
	}
	require.GreaterOrEqual(t, totalRules, 10)

	dashRaw, err := os.ReadFile(filepath.Join("..", "observability", "grafana-dashboard.json"))
	require.NoError(t, err)
	var dash struct {
		UID           string `json:"uid"`
		Title         string `json:"title"`
		SchemaVersion int    `json:"schemaVersion"`
		Panels        []struct {
			ID      int    `json:"id"`
			Title   string `json:"title"`
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
	}
	require.NoError(t, json.Unmarshal(dashRaw, &dash))
	require.Equal(t, "cordis-overview", dash.UID)
	require.NotEmpty(t, dash.Panels)
	for _, panel := range dash.Panels {
		require.NotEmpty(t, panel.Title)
		require.NotEmpty(t, panel.Targets)
		for _, target := range panel.Targets {
			require.True(t, containsKnownMetric(target.Expr), "panel %s expr does not reference a known Cordis metric: %s", panel.Title, target.Expr)
		}
	}
}

func containsKnownMetric(expr string) bool {
	for _, metric := range knownMetricSubstrings {
		if strings.Contains(expr, metric) {
			return true
		}
	}
	return false
}
