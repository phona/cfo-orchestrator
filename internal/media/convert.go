package media

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
)

// ConvertSilkToMp3 converts a .silk audio file to .mp3 using ffmpeg.
// Returns the path to the output .mp3 file.
func ConvertSilkToMp3(ctx context.Context, inputPath string) (string, error) {
	outputPath := strings.TrimSuffix(inputPath, ".silk") + ".mp3"

	cmd := exec.CommandContext(ctx, "ffmpeg",
		"-y",           // overwrite output
		"-i", inputPath,
		"-acodec", "libmp3lame",
		"-ar", "16000",
		"-ac", "1",
		outputPath,
	)

	if output, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("ffmpeg convert: %w\noutput: %s", err, string(output))
	}

	return outputPath, nil
}
