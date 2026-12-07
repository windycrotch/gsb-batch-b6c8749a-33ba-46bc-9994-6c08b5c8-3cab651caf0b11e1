package main

import "os"

// readFileTail returns the current contents of a log file. The blog log is
// small enough during a verification run; callers poll for a marker string.
func readFileTail(path string) ([]byte, error) {
	return os.ReadFile(path)
}
