package config

import (
	"strings"
	"testing"
)

func TestValidateUpstreamServiceURLRequiresExplicitEnvInCluster(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
	t.Setenv("USER_SERVICE_URL", "")

	err := validateUpstreamServiceURL("USER_SERVICE_URL", "http://localhost:8001")
	if err == nil {
		t.Fatal("expected validation error when USER_SERVICE_URL is not explicitly set in Kubernetes")
	}
}

func TestValidateUpstreamServiceURLAllowsClusterService(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
	t.Setenv("USER_SERVICE_URL", "http://user-service:8001")

	if err := validateUpstreamServiceURL("USER_SERVICE_URL", "http://user-service:8001"); err != nil {
		t.Fatalf("expected cluster service URL to validate, got %v", err)
	}
}

func fullCommsConfig() CommsConfig {
	return CommsConfig{
		Enabled: true,
		SMTP: SMTPConfig{
			Host:     "smtp.neosenth.com",
			User:     "mailer",
			Password: "secret",
		},
		TwoFactor: TwoFactorConfig{
			APIKey:           "key",
			PEID:             "peid",
			CTID:             "ctid",
			SenderID:         "NEOSNT",
			RetrieverAppHash: "AbCdEfGhIjK",
		},
	}
}

// TestCommsValidateEnabled covers the loud-misconfiguration startup gate:
// COMMS_ENABLED=true + MOCK=false with missing SMTP/2Factor config must fail
// (main log.Fatals on this, crashlooping the pod).
func TestCommsValidateEnabled(t *testing.T) {
	tests := []struct {
		name        string
		mutate      func(*CommsConfig)
		wantMissing []string
	}{
		{name: "fully configured passes"},
		{
			name:   "disabled lane needs nothing",
			mutate: func(c *CommsConfig) { *c = CommsConfig{Enabled: false} },
		},
		{
			name:   "mock mode needs no network config",
			mutate: func(c *CommsConfig) { *c = CommsConfig{Enabled: true, Mock: true} },
		},
		{
			name:        "missing SMTP host",
			mutate:      func(c *CommsConfig) { c.SMTP.Host = "" },
			wantMissing: []string{"SMTP_HOST"},
		},
		{
			name:        "missing SMTP user",
			mutate:      func(c *CommsConfig) { c.SMTP.User = "  " },
			wantMissing: []string{"SMTP_USER"},
		},
		{
			name:        "missing SMTP password",
			mutate:      func(c *CommsConfig) { c.SMTP.Password = "" },
			wantMissing: []string{"SMTP_PASSWORD"},
		},
		{
			name:        "missing 2Factor api key",
			mutate:      func(c *CommsConfig) { c.TwoFactor.APIKey = "" },
			wantMissing: []string{"TWO_FACTOR_API_KEY"},
		},
		{
			name:        "missing 2Factor peid",
			mutate:      func(c *CommsConfig) { c.TwoFactor.PEID = "" },
			wantMissing: []string{"TWO_FACTOR_PEID"},
		},
		{
			name:        "missing 2Factor ctid",
			mutate:      func(c *CommsConfig) { c.TwoFactor.CTID = "" },
			wantMissing: []string{"TWO_FACTOR_CTID"},
		},
		{
			name:        "missing 2Factor sender id",
			mutate:      func(c *CommsConfig) { c.TwoFactor.SenderID = "" },
			wantMissing: []string{"TWO_FACTOR_SENDER_ID"},
		},
		{
			name:        "missing app hash",
			mutate:      func(c *CommsConfig) { c.TwoFactor.RetrieverAppHash = "" },
			wantMissing: []string{"SMS_RETRIEVER_APP_HASH"},
		},
		{
			name: "multiple missing all listed",
			mutate: func(c *CommsConfig) {
				c.SMTP.Host = ""
				c.TwoFactor.APIKey = ""
			},
			wantMissing: []string{"SMTP_HOST", "TWO_FACTOR_API_KEY"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := fullCommsConfig()
			if tt.mutate != nil {
				tt.mutate(&cfg)
			}
			err := cfg.ValidateEnabled()
			if len(tt.wantMissing) == 0 {
				if err != nil {
					t.Fatalf("ValidateEnabled: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			for _, envName := range tt.wantMissing {
				if !strings.Contains(err.Error(), envName) {
					t.Errorf("error = %v, want mention of %s", err, envName)
				}
			}
		})
	}
}
