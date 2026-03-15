package egress_test

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	wiremock "github.com/wiremock/go-wiremock"
	"github.com/your-org/cfo-orchestrator/internal/egress"
	"github.com/your-org/cfo-orchestrator/internal/testutil"
)

func TestWechatSend_Success(t *testing.T) {
	wmClient, baseURL := testutil.StartWireMock(t)

	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/message/send")).
		WithQueryParam("access_token", wiremock.EqualTo("wx-token")).
		WithHeader("Content-Type", wiremock.EqualTo("application/json")).
		WithBodyPattern(wiremock.Contains(`"touser":"user-1"`)).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithBody(`{"errcode":0,"errmsg":"ok"}`),
		))

	sender := egress.NewWechatSender(baseURL, "wx-token")
	err := sender.Send(context.Background(), "user-1", "Hi from bot")
	require.NoError(t, err)
}

func TestWechatSend_ServerError(t *testing.T) {
	wmClient, baseURL := testutil.StartWireMock(t)

	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/message/send")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusInternalServerError).
				WithBody("server error"),
		))

	sender := egress.NewWechatSender(baseURL, "wx-token")
	err := sender.Send(context.Background(), "user-1", "Hi from bot")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "status 500")
}
