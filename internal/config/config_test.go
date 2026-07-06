package config

import "testing"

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
