package db

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ProfileRepo manages user_profiles in the database.
type ProfileRepo struct {
	Pool *pgxpool.Pool
}

// NewProfileRepo creates a ProfileRepo.
func NewProfileRepo(pool *pgxpool.Pool) *ProfileRepo {
	return &ProfileRepo{Pool: pool}
}

// Upsert inserts or updates a user profile.
func (r *ProfileRepo) Upsert(ctx context.Context, userID, personaSummary string, metaData map[string]interface{}, analyzedUpTo int64) error {
	metaJSON, err := json.Marshal(metaData)
	if err != nil {
		return fmt.Errorf("profile upsert: marshal meta: %w", err)
	}

	query := `
		INSERT INTO user_profiles (user_id, persona_summary, meta_data, analyzed_up_to, updated_at)
		VALUES ($1, $2, $3, $4, now())
		ON CONFLICT (user_id) DO UPDATE SET
			persona_summary = EXCLUDED.persona_summary,
			meta_data = EXCLUDED.meta_data,
			analyzed_up_to = EXCLUDED.analyzed_up_to,
			updated_at = now()
	`
	_, err = r.Pool.Exec(ctx, query, userID, personaSummary, metaJSON, analyzedUpTo)
	if err != nil {
		return fmt.Errorf("profile upsert: exec: %w", err)
	}

	return nil
}

// Get retrieves a user profile by user ID. Returns empty strings if not found.
func (r *ProfileRepo) Get(ctx context.Context, userID string) (personaSummary string, metaData map[string]interface{}, analyzedUpTo int64, err error) {
	query := `SELECT persona_summary, meta_data, analyzed_up_to FROM user_profiles WHERE user_id = $1`
	var metaJSON []byte
	err = r.Pool.QueryRow(ctx, query, userID).Scan(&personaSummary, &metaJSON, &analyzedUpTo)
	if err != nil {
		// Return empty on not found rather than error.
		return "", nil, 0, nil
	}
	if len(metaJSON) > 0 {
		_ = json.Unmarshal(metaJSON, &metaData)
	}
	return personaSummary, metaData, analyzedUpTo, nil
}
