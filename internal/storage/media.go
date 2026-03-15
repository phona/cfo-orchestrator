package storage

import (
	"fmt"
	"io"
	"mime/multipart"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
)

// Store manages local file storage under a base directory.
type Store struct {
	BaseDir string
}

// NewStore creates a Store rooted at baseDir.
func NewStore(baseDir string) *Store {
	return &Store{BaseDir: baseDir}
}

// Save persists an uploaded file to disk under {baseDir}/media/{mediaType}/{yyyy}/{mm}/{dd}/{uuid}{ext}.
// Returns the local file path.
func (s *Store) Save(fh *multipart.FileHeader, mediaType string) (string, error) {
	now := time.Now()
	dir := filepath.Join(
		s.BaseDir, "media", mediaType,
		now.Format("2006"), now.Format("01"), now.Format("02"),
	)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("storage: mkdir %s: %w", dir, err)
	}

	ext := filepath.Ext(fh.Filename)
	localPath := filepath.Join(dir, uuid.New().String()+ext)

	src, err := fh.Open()
	if err != nil {
		return "", fmt.Errorf("storage: open upload: %w", err)
	}
	defer src.Close()

	dst, err := os.Create(localPath)
	if err != nil {
		return "", fmt.Errorf("storage: create file: %w", err)
	}
	defer dst.Close()

	if _, err := io.Copy(dst, src); err != nil {
		return "", fmt.Errorf("storage: copy file: %w", err)
	}

	return localPath, nil
}
