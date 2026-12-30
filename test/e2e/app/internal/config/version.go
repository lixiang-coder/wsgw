package config

import "wsgw/pkgs/version_info"

const (
	application = "WebSocket Gateway / End-to-end Test / Application"
	version     = "0.0.1"
)

func GetVersionInfo() version_info.VersionInfo {
	return version_info.GetVersionInfo(application, version)
}
