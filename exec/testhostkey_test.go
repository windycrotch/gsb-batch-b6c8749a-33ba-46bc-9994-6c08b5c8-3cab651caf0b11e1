package exec

import (
	"crypto/ed25519"
	"crypto/rand"
	"fmt"

	"golang.org/x/crypto/ssh"
)

// newTestHostSigner generates an ephemeral host key for the stand-in SSH
// server. It is generated at test time so no key material is committed.
func newTestHostSigner() (ssh.Signer, error) {
	_, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate ed25519 key: %w", err)
	}
	return ssh.NewSignerFromKey(privateKey)
}
