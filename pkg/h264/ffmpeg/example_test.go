package ffmpeg

import (
	"os"
	"path/filepath"
	"runtime"
)

// readExampleH264 locates the shared example clip shipped next to the pure-Go
// h264 helper package (pkg/h264/example.h264), regardless of the test working
// directory.
func readExampleH264() ([]byte, error) {
	_, thisFile, _, _ := runtime.Caller(0)
	candidates := []string{
		filepath.Join(filepath.Dir(thisFile), "..", "example.h264"),
		filepath.Join("..", "example.h264"),
		"example.h264",
	}
	for _, p := range candidates {
		if data, err := os.ReadFile(p); err == nil {
			return data, nil
		}
	}
	return os.ReadFile(filepath.Join(filepath.Dir(thisFile), "..", "example.h264"))
}
