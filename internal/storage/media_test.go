package storage_test

import (
	"bytes"
	"mime/multipart"
	"net/textproto"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/your-org/cfo-orchestrator/internal/storage"
)

// createFileHeader creates a multipart.FileHeader for testing.
func createFileHeader(t *testing.T, filename string, content []byte) *multipart.FileHeader {
	t.Helper()
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)

	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", `form-data; name="file"; filename="`+filename+`"`)
	h.Set("Content-Type", "application/octet-stream")

	part, err := writer.CreatePart(h)
	require.NoError(t, err)
	_, err = part.Write(content)
	require.NoError(t, err)
	writer.Close()

	reader := multipart.NewReader(&buf, writer.Boundary())
	form, err := reader.ReadForm(1 << 20)
	require.NoError(t, err)

	files := form.File["file"]
	require.Len(t, files, 1)
	return files[0]
}

func TestStore_Save(t *testing.T) {
	tmpDir := t.TempDir()
	store := storage.NewStore(tmpDir)

	fh := createFileHeader(t, "photo.jpg", []byte("fake-image-data"))

	path, err := store.Save(fh, "image")
	require.NoError(t, err)

	// Verify path structure: {baseDir}/media/image/{yyyy}/{mm}/{dd}/{uuid}.jpg
	pattern := regexp.MustCompile(`media/image/\d{4}/\d{2}/\d{2}/[0-9a-f-]+\.jpg$`)
	assert.Regexp(t, pattern, path)

	// Verify file exists and has correct content.
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, []byte("fake-image-data"), data)
}

func TestStore_Save_CreatesDirectories(t *testing.T) {
	tmpDir := t.TempDir()
	store := storage.NewStore(tmpDir)

	fh := createFileHeader(t, "audio.mp3", []byte("fake-audio"))

	path, err := store.Save(fh, "voice")
	require.NoError(t, err)

	// Verify the directory was created.
	dir := filepath.Dir(path)
	info, err := os.Stat(dir)
	require.NoError(t, err)
	assert.True(t, info.IsDir())
}
