package testutil

import (
	"context"
	"testing"

	wiremock "github.com/wiremock/go-wiremock"
	wmtc "github.com/wiremock/wiremock-testcontainers-go"
)

// StartWireMock starts a WireMock container and returns the client and base URL.
// The container is stopped automatically when the test completes.
func StartWireMock(t *testing.T) (*wiremock.Client, string) {
	t.Helper()
	ctx := context.Background()

	container, err := wmtc.RunContainerAndStopOnCleanup(ctx, t)
	if err != nil {
		t.Fatalf("wiremock: start container: %v", err)
	}

	baseURL, err := wmtc.GetURI(ctx, container)
	if err != nil {
		t.Fatalf("wiremock: get URI: %v", err)
	}

	client := wiremock.NewClient(baseURL)

	t.Cleanup(func() {
		_ = client.Reset()
	})

	return client, baseURL
}
