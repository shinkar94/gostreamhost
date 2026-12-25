package gostreamhost

import (
	"log"

	dda "github.com/shinkar94/godesktopdup"
	gogdidesktop "github.com/shinkar94/gogdidesktop"
)

// captureSource is the single interface both capture backends (DDA, GDI) satisfy.
type captureSource interface {
	GetSize() (int, int, error)
	GetFrameBGRA(buffer []byte, timeoutMs uint) error
	SetCaptureCursor(enabled bool)
	Release()
}

// newCaptureSource builds the requested backend; "auto" tries DDA first and falls back to GDI.
func newCaptureSource(monitorIndex uint, backend string) (captureSource, string, error) {
	switch backend {
	case "gdi":
		src, err := gogdidesktop.New(monitorIndex)
		if src == nil {
			return nil, "gdi", err
		}
		return src, "gdi", err
	case "dda":
		src, err := dda.New(monitorIndex)
		return src, "dda", err
	}
	if src, err := dda.New(monitorIndex); err == nil {
		return src, "dda", nil
	} else {
		log.Printf("[gostreamhost monitor %d] DDA unavailable: %v — falling back to GDI", monitorIndex, err)
	}
	src, err := gogdidesktop.New(monitorIndex)
	if src == nil {
		return nil, "gdi", err
	}
	return src, "gdi", err
}

var newCaptureSourceFn = newCaptureSource
