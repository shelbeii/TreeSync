package version

// Version is the single canonical release version for TreeSync binaries, APIs, and diagnostics.
// Can be overridden at build time via: -ldflags "-X github.com/treesync/treesync/internal/version.Version=vX.Y.Z"
var Version = "v1.4.3"
