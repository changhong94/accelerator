package store

import (
	"context"
	"errors"
)

const MaxBatchKeys = 8192
const MaxBatchObjectBytes = 32 << 20

// ErrBatchUnsupported is only returned before any object has been delivered.
// Corruption, absence and interrupted streams must never trigger fallback.
var ErrBatchUnsupported = errors.New("store: batch reads unsupported")

// BatchKey bounds the encoded object before backend work is scheduled.
// The limit is a resource bound, not evidence of content authenticity.
type BatchKey struct {
	Key      ContentKey
	MaxBytes uint32
}

// BatchGetter delivers complete objects in request order. Data is borrowed
// only until consume returns. Success requires all objects AND terminal EOF.
// consume must not publish successful restore until GetMany itself succeeds.
type BatchGetter interface {
	GetMany(context.Context, Partition, []BatchKey, func(int, []byte) error) error
}
