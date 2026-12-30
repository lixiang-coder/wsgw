package version_info

import (
	"fmt"
	"runtime/debug"
)

const unknown = "unknown"

// buildTime is set by the build tasks, with the linker flag -X.
var buildTime = unknown

// VersionInfo holds information about the application's version
type VersionInfo struct {
	Application string `json:"application"`
	Version     string `json:"version"`
	Commit      string `json:"commit"`
	CommitTime  string `json:"commitTime"`
	// Modified tells whether there were uncommitted changes at the time of the build.
	Modified  bool   `json:"modified"`
	BuildTime string `json:"buildTime"`
}

// GetVersionInfo returns basic information about the application. The commit is what Go recorded in the executable:
// it's unknown in tests and in builds outside a git repository.
func GetVersionInfo(application string, version string) VersionInfo {
	var settings []debug.BuildSetting
	if buildInfo, ok := debug.ReadBuildInfo(); ok {
		settings = buildInfo.Settings
	}
	return newVersionInfo(application, version, settings)
}

func newVersionInfo(application string, version string, settings []debug.BuildSetting) VersionInfo {
	versionInfo := VersionInfo{
		Application: application,
		Version:     version,
		Commit:      unknown,
		CommitTime:  unknown,
		BuildTime:   buildTime,
	}

	for _, setting := range settings {
		switch setting.Key {
		case "vcs.revision":
			versionInfo.Commit = setting.Value
		case "vcs.time":
			versionInfo.CommitTime = setting.Value
		case "vcs.modified":
			versionInfo.Modified = setting.Value == "true"
		}
	}

	return versionInfo
}

func (v VersionInfo) String() string {
	return fmt.Sprintf(
		"APPLICATION=%s\nVERSION=%s\nCOMMIT=%s\nCOMMIT_TIME=%s\nMODIFIED=%t\nBUILD_TIME=%s\n",
		v.Application, v.Version, v.Commit, v.CommitTime, v.Modified, v.BuildTime,
	)
}
