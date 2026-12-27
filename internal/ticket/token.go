package ticket

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"math/big"

	"github.com/google/uuid"
)

const (
	tokenLen      = 22
	slugLen       = 12
	tokenAlphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
)

func deriveToken(secret []byte, queueID int64, key uuid.UUID) string {
	mac := hmac.New(sha256.New, secret)
	var id [8]byte
	binary.BigEndian.PutUint64(id[:], uint64(queueID))
	mac.Write(id[:])
	mac.Write(key[:])
	n := new(big.Int).SetBytes(mac.Sum(nil)[:16])

	base := big.NewInt(int64(len(tokenAlphabet)))
	out := make([]byte, tokenLen)
	mod := new(big.Int)
	for i := tokenLen - 1; i >= 0; i-- {
		n.QuoRem(n, base, mod)
		out[i] = tokenAlphabet[mod.Int64()]
	}
	return string(out)
}

func hashToken(token string) []byte {
	sum := sha256.Sum256([]byte(token))
	return sum[:]
}

func ticketRef(tokenHash []byte) string {
	return base64.RawURLEncoding.EncodeToString(tokenHash[:16])
}
