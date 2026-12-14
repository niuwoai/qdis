package metrics

import "os"

func currentRSS() (uint64, bool) {
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0, false
	}
	return parseStatmRSS(string(data), uint64(os.Getpagesize()))
}
