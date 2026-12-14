//go:build !linux && !darwin

package metrics

func statFilesystem(string) Filesystem { return Filesystem{} }
func currentRSS() (uint64, bool)       { return 0, false }
func peakRSS() (uint64, bool)          { return 0, false }
