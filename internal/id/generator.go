// Package id provides the production ID generator. IDs use a stable prefix
// plus 16 random bytes rendered as lowercase hex (e.g. tsk_9f2c...).
package id

import (
	"crypto/rand"
	"encoding/hex"
)

// Generator implements domain.IDGenerator using crypto/rand.
type Generator struct{}

// New returns the production generator.
func New() *Generator { return &Generator{} }

// New returns prefix + 32 hex characters. The interface cannot return an error;
// a failing OS entropy source is unrecoverable, so it panics rather than
// silently emitting predictable IDs.
func (g *Generator) New(prefix string) string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("id: crypto/rand failed: " + err.Error())
	}
	return prefix + hex.EncodeToString(b[:])
}
