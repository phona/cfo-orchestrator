package db_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/your-org/cfo-orchestrator/internal/db"
	"github.com/your-org/cfo-orchestrator/internal/testutil"
)

func TestUpsert_Insert(t *testing.T) {
	pool := testutil.StartPostgres(t)
	repo := db.NewProfileRepo(pool)
	ctx := context.Background()

	meta := map[string]interface{}{"lang": "en", "tier": "free"}
	err := repo.Upsert(ctx, "user-1", "friendly and curious", meta)
	require.NoError(t, err)

	persona, gotMeta, err := repo.Get(ctx, "user-1")
	require.NoError(t, err)
	assert.Equal(t, "friendly and curious", persona)
	assert.Equal(t, "en", gotMeta["lang"])
	assert.Equal(t, "free", gotMeta["tier"])
}

func TestUpsert_Update(t *testing.T) {
	pool := testutil.StartPostgres(t)
	repo := db.NewProfileRepo(pool)
	ctx := context.Background()

	// Initial insert.
	err := repo.Upsert(ctx, "user-2", "initial persona", map[string]interface{}{"v": float64(1)})
	require.NoError(t, err)

	// Update with new persona.
	err = repo.Upsert(ctx, "user-2", "updated persona", map[string]interface{}{"v": float64(2)})
	require.NoError(t, err)

	persona, meta, err := repo.Get(ctx, "user-2")
	require.NoError(t, err)
	assert.Equal(t, "updated persona", persona)
	assert.Equal(t, float64(2), meta["v"])
}

func TestGet_NotFound(t *testing.T) {
	pool := testutil.StartPostgres(t)
	repo := db.NewProfileRepo(pool)
	ctx := context.Background()

	persona, meta, err := repo.Get(ctx, "nonexistent")
	require.NoError(t, err)
	assert.Empty(t, persona)
	assert.Nil(t, meta)
}
