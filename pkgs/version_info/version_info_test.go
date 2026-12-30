package version_info

import (
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCommitFromBuildSettings(t *testing.T) {
	versionInfo := newVersionInfo("Some App", "1.2.3", []debug.BuildSetting{
		{Key: "GOOS", Value: "linux"},
		{Key: "vcs.revision", Value: "0123abc"},
		{Key: "vcs.time", Value: "2026-12-29T18:40:50Z"},
		{Key: "vcs.modified", Value: "true"},
	})

	assert.Equal(t, VersionInfo{
		Application: "Some App",
		Version:     "1.2.3",
		Commit:      "0123abc",
		CommitTime:  "2026-12-29T18:40:50Z",
		Modified:    true,
		BuildTime:   "unknown",
	}, versionInfo)
}

func TestUnknownCommit(t *testing.T) {
	assert.Equal(t, VersionInfo{
		Application: "Some App",
		Version:     "1.2.3",
		Commit:      "unknown",
		CommitTime:  "unknown",
		BuildTime:   "unknown",
	}, newVersionInfo("Some App", "1.2.3", nil))
}
