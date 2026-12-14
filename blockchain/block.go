package blockchain

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/bits"
)

const GENESIS_HASH = "816534932c2b7154836da6afc367695e6337db8a921823784c14378abed4f7d7"

type Block struct {
	Index     int
	Timestamp int64
	Data      string
	PrevHash  string
	Hash      string
	Nonce     int
}

func calcHash(b Block) string {
	record := fmt.Sprintf("%d|%d|%s|%s|%d", b.Index, b.Timestamp, b.Data, b.PrevHash, b.Nonce)
	sum := sha256.Sum256([]byte(record))
	return hex.EncodeToString(sum[:])
}

func leadingZeroBits(hexHash string) int {
	raw, err := hex.DecodeString(hexHash)
	if err != nil {
		return 0
	}
	n := 0
	for _, by := range raw {
		if by == 0 {
			n += 8
			continue
		}
		n += bits.LeadingZeros8(by)
		break
	}
	return n
}

func meetsDifficulty(hexHash string, difficulty int) bool {
	return leadingZeroBits(hexHash) >= difficulty
}

func mineBlock(b *Block, difficulty int) {
	for {
		b.Hash = calcHash(*b)
		if meetsDifficulty(b.Hash, difficulty) {
			return
		}
		b.Nonce++
	}
}

func earlier(a, b Block) bool {
	if a.Timestamp != b.Timestamp {
		return a.Timestamp < b.Timestamp
	}
	return a.Hash < b.Hash
}

func validBlock(b Block, difficulty int) bool {
	if b.Index <= 0 {
		return false
	}
	if b.Hash != calcHash(b) {
		return false
	}
	return meetsDifficulty(b.Hash, difficulty)
}

func validChain(chain []Block, difficulty int) bool {
	if len(chain) == 0 {
		return false
	}
	if chain[0].Index != 0 || chain[0].Hash != GENESIS_HASH {
		return false
	}
	for i := 1; i < len(chain); i++ {
		if chain[i].Index != i {
			return false
		}
		if chain[i].PrevHash != chain[i-1].Hash {
			return false
		}
		if !validBlock(chain[i], difficulty) {
			return false
		}
	}
	return true
}
