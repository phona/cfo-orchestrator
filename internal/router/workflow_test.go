package router_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/your-org/cfo-orchestrator/internal/router"
)

func TestNewRouter_ValidJSON(t *testing.T) {
	r, err := router.NewRouter(`{"voice":"app-voice","text":"app-text","default":"app-default"}`)
	require.NoError(t, err)
	assert.NotNil(t, r)
}

func TestNewRouter_InvalidJSON(t *testing.T) {
	_, err := router.NewRouter(`{invalid`)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "parse WORKFLOW_MAP")
}

func TestSelectKey_AliasMatch(t *testing.T) {
	r, err := router.NewRouter(`{"my-alias":"app-alias","text":"app-text","default":"app-default"}`)
	require.NoError(t, err)

	key, err := r.SelectKey("my-alias", "text")
	require.NoError(t, err)
	assert.Equal(t, "app-alias", key)
}

func TestSelectKey_MsgTypeMatch(t *testing.T) {
	r, err := router.NewRouter(`{"voice":"app-voice","text":"app-text","default":"app-default"}`)
	require.NoError(t, err)

	key, err := r.SelectKey("unknown-alias", "text")
	require.NoError(t, err)
	assert.Equal(t, "app-text", key)
}

func TestSelectKey_DefaultMatch(t *testing.T) {
	r, err := router.NewRouter(`{"voice":"app-voice","default":"app-default"}`)
	require.NoError(t, err)

	key, err := r.SelectKey("unknown", "image")
	require.NoError(t, err)
	assert.Equal(t, "app-default", key)
}

func TestSelectKey_NoMatch(t *testing.T) {
	r, err := router.NewRouter(`{"voice":"app-voice"}`)
	require.NoError(t, err)

	_, err = r.SelectKey("unknown", "image")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no API key found")
}
