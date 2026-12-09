package main

import (
	"strings"
	"testing"
)

func TestSandboxGliaSourceIsThisGliasOwnCommit(t *testing.T) {
	if got, err := sandboxGliaSource("abc123", false); err != nil || got != packagePath+"@abc123" {
		t.Errorf("clean build: %q, %v, want its own commit", got, err)
	}
	for name, tc := range map[string]struct {
		commit   string
		modified bool
	}{"modified": {"abc123", true}, "unknown commit": {"", false}} {
		if _, err := sandboxGliaSource(tc.commit, tc.modified); err == nil || !strings.Contains(err.Error(), "go install") {
			t.Errorf("%s: err %v, want one that says how to install a glia that can be fetched", name, err)
		}
	}
}
