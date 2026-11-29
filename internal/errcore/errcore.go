// Package errcore defines the sentinel errors and structured error types
// shared by the engine and its on-disk formats.
package errcore

import (
	"errors"
	"fmt"
)

// Sentinel errors. Callers test them with errors.Is.
var (
	// ErrCorrupt reports damaged on-disk data that cannot be explained by a
	// torn tail.
	ErrCorrupt = errors.New("lsm: corrupt")
	// ErrUnsupportedVersion reports an on-disk format version newer than this
	// build understands.
	ErrUnsupportedVersion = errors.New("lsm: unsupported version")
	// ErrNotExist reports a file that should exist but does not.
	ErrNotExist = errors.New("lsm: does not exist")
	// ErrNoSnapshot reports a sequence number that is not a committed batch
	// boundary, so no snapshot can be taken there.
	ErrNoSnapshot = errors.New("lsm: no snapshot at sequence")
	// ErrClosed reports use of a closed engine.
	ErrClosed = errors.New("lsm: engine closed")
)

// CorruptError carries the file name and byte offset of damage. It never
// carries key or value contents.
type CorruptError struct {
	File   string
	Offset int64
	Reason string
}

func (e *CorruptError) Error() string {
	if e.Reason == "" {
		return fmt.Sprintf("lsm: corrupt %s at offset %d", e.File, e.Offset)
	}
	return fmt.Sprintf("lsm: corrupt %s at offset %d: %s", e.File, e.Offset, e.Reason)
}

// Is makes errors.Is(err, ErrCorrupt) true.
func (e *CorruptError) Is(target error) bool { return target == ErrCorrupt }

// Unwrap also exposes ErrCorrupt to errors.Is through wrapping.
func (e *CorruptError) Unwrap() error { return ErrCorrupt }

// UnsupportedVersionError carries the file name and the version found.
type UnsupportedVersionError struct {
	File      string
	Version   uint32
	Supported uint32
}

func (e *UnsupportedVersionError) Error() string {
	return fmt.Sprintf("lsm: %s has format version %d, this build supports up to %d",
		e.File, e.Version, e.Supported)
}

// Is makes errors.Is(err, ErrUnsupportedVersion) true.
func (e *UnsupportedVersionError) Is(target error) bool { return target == ErrUnsupportedVersion }

// Unwrap also exposes ErrUnsupportedVersion to errors.Is through wrapping.
func (e *UnsupportedVersionError) Unwrap() error { return ErrUnsupportedVersion }

// NotExistError names the missing file.
type NotExistError struct{ File string }

func (e *NotExistError) Error() string { return "lsm: missing file " + e.File }

// Is makes errors.Is(err, ErrNotExist) true.
func (e *NotExistError) Is(target error) bool { return target == ErrNotExist }

// Unwrap also exposes ErrNotExist to errors.Is through wrapping.
func (e *NotExistError) Unwrap() error { return ErrNotExist }

// NewCorrupt builds a CorruptError.
func NewCorrupt(file string, offset int64, reason string) *CorruptError {
	return &CorruptError{File: file, Offset: offset, Reason: reason}
}

// ErrNotFound reports a key with no visible value.
var ErrNotFound = errors.New("lsm: not found")
