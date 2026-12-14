package base58

import (
	"encoding/binary"
	"errors"
	"math/bits"
	"unsafe"
)

const (
	limbDigits = 10
	limbRadix  = 430804206899405824 // 58^10
)

var (
	ErrInvalidChar   = errors.New("base58: invalid base58 character")
	ErrInvalidLength = errors.New("base58: invalid encoded length")
	ErrValueTooLarge = errors.New("base58: decoded value too large for output size")
	ErrLeadingZeros  = errors.New("base58: leading '1' count does not match leading zero bytes")
)

// Decode decodes a base58 string to bytes. Each leading '1' in encoded
// produces a leading zero byte in the output. Empty input produces an empty
// (non-nil) slice.
//
// Encoded lengths matching a 32 or 64-byte representation — the common Solana
// sizes — are dispatched to the matrix-multiply fast paths (Decode32 /
// Decode64), which are ~10x faster than the long-multiplication fallback. A
// 32-byte value always encodes to 32-44 base58 chars; 64-byte to 64-88. The
// fast paths reject inputs whose natural byte count differs (via leading-zero
// validation), so we fall back to long multiplication on error.
func Decode(encoded string) ([]byte, error) {
	if len(encoded) == 0 {
		return []byte{}, nil
	}

	encLen := len(encoded)
	if encLen >= 32 && encLen <= EncodedMaxLen32 {
		var dst [32]byte
		if err := Decode32(encoded, &dst); err == nil {
			out := make([]byte, 32)
			copy(out, dst[:])
			return out, nil
		}
	}
	if encLen >= 64 && encLen <= EncodedMaxLen64 {
		var dst [64]byte
		if err := Decode64(encoded, &dst); err == nil {
			out := make([]byte, 64)
			copy(out, dst[:])
			return out, nil
		}
	}

	return decodeLong(encoded)
}

func decodeLong(encoded string) ([]byte, error) {
	zeros := 0
	for zeros < len(encoded) && encoded[zeros] == '1' {
		zeros++
	}

	limbs, err := decodeLimbs(encoded[zeros:])
	if err != nil {
		return nil, err
	}

	size := 0
	if n := len(limbs); n > 0 {
		size = (n-1)*8 + (bits.Len64(limbs[n-1])+7)/8
	}
	out := make([]byte, zeros+size)
	putLimbs(out[zeros:], limbs)
	return out, nil
}

// decodeLimbs returns the value of encoded as little-endian base 2^64 limbs.
func decodeLimbs(encoded string) ([]uint64, error) {
	limbs := make([]uint64, 0, len(encoded)*733/8000+2)
	step := len(encoded) % limbDigits
	if step == 0 {
		step = limbDigits
	}

	for len(encoded) > 0 {
		chunk, err := decodeChunk(encoded[:step])
		if err != nil {
			return nil, err
		}
		limbs = mulAdd(limbs, chunk)
		encoded = encoded[step:]
		step = limbDigits
	}
	return limbs, nil
}

func decodeChunk(chunk string) (uint64, error) {
	var value uint64
	for i := range len(chunk) {
		c := chunk[i]
		if c < '1' || c > 'z' {
			return 0, ErrInvalidChar
		}
		digit := base58Inverse[c-'1']
		if digit == base58InvalidDigit {
			return 0, ErrInvalidChar
		}
		value = value*58 + uint64(digit)
	}
	return value, nil
}

func mulAdd(limbs []uint64, carry uint64) []uint64 {
	for i, limb := range limbs {
		hi, lo := bits.Mul64(limb, limbRadix)
		lo, overflow := bits.Add64(lo, carry, 0)
		limbs[i] = lo
		carry = hi + overflow
	}
	if carry != 0 {
		limbs = append(limbs, carry)
	}
	return limbs
}

func putLimbs(dst []byte, limbs []uint64) {
	var word [8]byte
	end := len(dst)
	for _, limb := range limbs {
		binary.BigEndian.PutUint64(word[:], limb)
		n := min(len(word), end)
		copy(dst[end-n:end], word[len(word)-n:])
		end -= n
	}
}

// Decode32 decodes a base58 string into a 32-byte array.
func Decode32(encoded string, dst *[32]byte) error {
	encLen := len(encoded)
	if encLen == 0 || encLen > raw58Sz32 {
		return ErrInvalidLength
	}
	if useAVX2 && encLen >= 32 && encLen <= EncodedMaxLen32 {
		switch decode32AVX2(unsafe.StringData(encoded), encLen, dst) {
		case 1:
			return ErrInvalidChar
		case 2:
			return ErrValueTooLarge
		}
		return validateLeadingZeros(encoded, dst[:])
	}
	return decode32Generic(encoded, dst)
}

func decode32Generic(encoded string, dst *[32]byte) error {
	encLen := len(encoded)
	var raw [raw58Sz32]byte
	offset := raw58Sz32 - encLen
	for i := range encLen {
		c := encoded[i]
		if c < '1' || c > 'z' {
			return ErrInvalidChar
		}
		digit := base58Inverse[c-'1']
		if digit == base58InvalidDigit {
			return ErrInvalidChar
		}
		raw[offset+i] = digit
	}

	var intermediate [intermediateSz32]uint64
	for i := range intermediateSz32 {
		intermediate[i] = uint64(raw[5*i+0])*11316496 +
			uint64(raw[5*i+1])*195112 +
			uint64(raw[5*i+2])*3364 +
			uint64(raw[5*i+3])*58 +
			uint64(raw[5*i+4])
	}

	// Matrix-vector multiply (assembly on arm64, Go on other archs).
	var bin [binarySz32]uint64
	decodeMatMul32(&intermediate, &bin)

	for i := binarySz32 - 1; i >= 1; i-- {
		bin[i-1] += bin[i] >> 32
		bin[i] &= 0xFFFFFFFF
	}

	if bin[0] > 0xFFFFFFFF {
		return ErrValueTooLarge
	}

	for i := range binarySz32 {
		binary.BigEndian.PutUint32(dst[i*4:i*4+4], uint32(bin[i]))
	}

	return validateLeadingZeros(encoded, dst[:])
}

// Decode64 decodes a base58 string into a 64-byte array.
func Decode64(encoded string, dst *[64]byte) error {
	encLen := len(encoded)
	if encLen == 0 || encLen > raw58Sz64 {
		return ErrInvalidLength
	}
	if useAVX2 && encLen >= 64 && encLen <= EncodedMaxLen64 {
		switch decode64AVX2(unsafe.StringData(encoded), encLen, dst) {
		case 1:
			return ErrInvalidChar
		case 2:
			return ErrValueTooLarge
		}
		return validateLeadingZeros(encoded, dst[:])
	}
	return decode64Generic(encoded, dst)
}

func decode64Generic(encoded string, dst *[64]byte) error {
	encLen := len(encoded)
	var raw [raw58Sz64]byte
	offset := raw58Sz64 - encLen
	for i := range encLen {
		c := encoded[i]
		if c < '1' || c > 'z' {
			return ErrInvalidChar
		}
		digit := base58Inverse[c-'1']
		if digit == base58InvalidDigit {
			return ErrInvalidChar
		}
		raw[offset+i] = digit
	}

	var intermediate [intermediateSz64]uint64
	for i := range intermediateSz64 {
		intermediate[i] = uint64(raw[5*i+0])*11316496 +
			uint64(raw[5*i+1])*195112 +
			uint64(raw[5*i+2])*3364 +
			uint64(raw[5*i+3])*58 +
			uint64(raw[5*i+4])
	}

	// Plain uint64 accumulation — each product is ≤ 2^62 and the sum
	// of 18 terms stays under 2^64 (verified by Firedancer analysis).
	var bin [binarySz64]uint64
	for k := range binarySz64 {
		var acc uint64
		for i := range intermediateSz64 {
			acc += intermediate[i] * uint64(decTable64[i][k])
		}
		bin[k] = acc
	}

	for i := binarySz64 - 1; i >= 1; i-- {
		bin[i-1] += bin[i] >> 32
		bin[i] &= 0xFFFFFFFF
	}

	if bin[0] > 0xFFFFFFFF {
		return ErrValueTooLarge
	}

	for i := range binarySz64 {
		binary.BigEndian.PutUint32(dst[i*4:i*4+4], uint32(bin[i]))
	}

	return validateLeadingZeros(encoded, dst[:])
}

// validateLeadingZeros verifies that the number of leading '1' characters in
// the encoded input equals the number of leading zero bytes in the decoded
// output. This is a required invariant of base58: each leading zero byte in
// the raw value is represented by exactly one '1' in the encoding.
func validateLeadingZeros(encoded string, dst []byte) error {
	inLeading1s := 0
	for i := 0; i < len(encoded) && encoded[i] == '1'; i++ {
		inLeading1s++
	}

	outLeading0s := 0
	for _, b := range dst {
		if b != 0 {
			break
		}
		outLeading0s++
	}

	if inLeading1s != outLeading0s {
		return ErrLeadingZeros
	}
	return nil
}
