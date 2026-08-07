package config

import "testing"

func TestLoadAOFRewriteSettings(t *testing.T) {
	t.Setenv("AOF_AUTO_REWRITE_BYTES", "5368709120")
	t.Setenv("AOF_REWRITE_REPLAY_BATCH", "250000")
	t.Setenv("AOF_REWRITE_REPLAY_PAUSE_MS", "3")

	cfg := Load()
	if cfg.AOFAutoRewriteBytes != 5*1024*1024*1024 {
		t.Fatalf("AOFAutoRewriteBytes = %d", cfg.AOFAutoRewriteBytes)
	}
	if cfg.AOFRewriteReplayBatch != 250_000 {
		t.Fatalf("AOFRewriteReplayBatch = %d", cfg.AOFRewriteReplayBatch)
	}
	if cfg.AOFRewriteReplayPauseMS != 3 {
		t.Fatalf("AOFRewriteReplayPauseMS = %d", cfg.AOFRewriteReplayPauseMS)
	}
}

func TestLoadAOFRewriteDefaults(t *testing.T) {
	t.Setenv("AOF_AUTO_REWRITE_BYTES", "")
	t.Setenv("AOF_REWRITE_REPLAY_BATCH", "")
	t.Setenv("AOF_REWRITE_REPLAY_PAUSE_MS", "")

	cfg := Load()
	if cfg.AOFAutoRewriteBytes != 256*1024*1024 {
		t.Fatalf("AOFAutoRewriteBytes = %d", cfg.AOFAutoRewriteBytes)
	}
	if cfg.AOFRewriteReplayBatch != 500_000 || cfg.AOFRewriteReplayPauseMS != 5 {
		t.Fatalf("rewrite pacing defaults = %d/%d", cfg.AOFRewriteReplayBatch, cfg.AOFRewriteReplayPauseMS)
	}
}
