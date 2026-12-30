package config

import (
	"testing"

	"github.com/BurntSushi/toml"
)

func TestCronConfig_FailUndelivered(t *testing.T) {
	for text, want := range map[string]bool{"": false, "[cron]\nsilent = true": false, "[cron]\nfail_undelivered = true": true} {
		var cfg Config
		if _, err := toml.Decode(text, &cfg); err != nil {
			t.Fatal(err)
		}
		if got := cfg.Cron.FailUndelivered != nil && *cfg.Cron.FailUndelivered; got != want {
			t.Errorf("%q: %v, want %v", text, got, want)
		}
	}
}
