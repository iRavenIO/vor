// Package domain holds the types of Vör that know no store and no route.
package domain

// ReceiptKey is one of the two keys with which Vör signs the blocks of an epoch.
type ReceiptKey struct {
	Epoch     int64  `json:"epoch"`
	Alg       string `json:"alg"`
	KeyID     string `json:"key_id"`
	PublicKey []byte `json:"public_key"`
	// FromBlock is the first block of the epoch, and 0 until one is written.
	FromBlock int64 `json:"from_block"`
	// SealedPrivate is the private part as the key service sealed it. No answer holds it.
	SealedPrivate string `json:"-"`
}
