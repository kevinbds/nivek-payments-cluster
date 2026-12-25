package platform

import "runtime/debug"

// Revision is the commit this binary was built from, empty when unknown.
func Revision() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "vcs.revision" {
				return s.Value
			}
		}
	}
	return ""
}

// Version is what a service says about itself: SERVICE_VERSION, or the start of
// the revision.
func Version() string {
	r := Revision()
	if r == "" {
		r = "dev"
	}
	return Env("SERVICE_VERSION", r[:min(len(r), 12)])
}
