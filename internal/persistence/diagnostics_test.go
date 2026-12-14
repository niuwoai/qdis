package persistence

import (
	"errors"
	"os"
	"testing"
)

func TestSampleLogRecordsIOFailure(t *testing.T) {
	for _, mode := range []string{AOFSyncAlways, AOFSyncEverySec} {
		t.Run(mode, func(t *testing.T) {
			f, err := os.CreateTemp(t.TempDir(), "sample")
			if err != nil {
				t.Fatal(err)
			}
			a := NewAOF(f.Name(), mode, nil)
			a.file = f
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			if mode == AOFSyncAlways {
				err = a.appendEntry(AOFEntry{Type: "tenant_delete"})
			} else {
				err = a.Sync()
			}
			if s, ok := a.SampleLog(); err == nil || !ok || !s.Fault {
				t.Fatal("missing write or sync failure in diagnostic sample")
			}
		})
	}
}

func TestSampleLogDoesNotFlushOrWaitForWriter(t *testing.T) {
	a := NewAOF("", AOFSyncEverySec, nil)
	a.written, a.epoch = 55, 3
	a.pending = make([]byte, 12)
	a.flushErr = errors.New("private error")
	s, ok := a.SampleLog()
	if !ok || s.Bytes != 67 || s.Written != 55 || s.Epoch != 3 || !s.Fault || len(a.pending) != 12 {
		t.Fatal("unexpected AOF sample")
	}
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if _, ok := a.SampleLog(); ok {
		t.Fatal("a busy writer should be reported as unknown")
	}
}
