//go:build (!windows && !linux) || !amd64

package storage

func nativeDurableFileOps() (durableFileOps, error) {
	return durableFileOps{}, ErrDurableFileUnsupported
}

func durableVolumeSupported(string, durableVolume) bool { return false }
