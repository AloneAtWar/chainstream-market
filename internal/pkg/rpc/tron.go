package rpc

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"strings"

	"github.com/AloneAtWar/chainstream-market/internal/pkg/asset"
	"github.com/btcsuite/btcutil/base58"
	"github.com/ethereum/go-ethereum/common"
)

// tronAddressPrefix is the version byte of a TRON address payload.
const tronAddressPrefix = 0x41

// tronHexAddress decodes a base58check TRON address (T...) into the 20-byte
// address the TVM's ABI uses.
//
// tronHexAddress 把 base58check 编码的 TRON 地址（T...）解码成 ABI 使用的 20 字节地址。
func tronHexAddress(address string) (common.Address, error) {
	decoded := base58.Decode(address)
	if len(decoded) != 1+common.AddressLength+4 || decoded[0] != tronAddressPrefix {
		return common.Address{}, errors.New("not a TRON address")
	}
	payload, checksum := decoded[:1+common.AddressLength], decoded[1+common.AddressLength:]
	first := sha256.Sum256(payload)
	second := sha256.Sum256(first[:])
	if !bytes.Equal(second[:4], checksum) {
		return common.Address{}, errors.New("bad TRON address checksum")
	}
	return common.BytesToAddress(payload[1:]), nil
}

// TronHexAddress decodes a base58check TRON address (T...) into its 20-byte
// EVM/TVM address.
//
// TronHexAddress 把 base58check 编码的 TRON 地址（T...）解码成 20 字节地址。
func TronHexAddress(address string) (common.Address, error) {
	return tronHexAddress(address)
}

// TronBase58Address encodes a 20-byte address as a TRON base58check address (T...).
//
// TronBase58Address 把 20 字节地址编码为 TRON base58check 地址（T...）。
func TronBase58Address(address common.Address) string {
	payload := make([]byte, 1+common.AddressLength, 1+common.AddressLength+4)
	payload[0] = tronAddressPrefix
	copy(payload[1:], address.Bytes())
	first := sha256.Sum256(payload)
	second := sha256.Sum256(first[:])
	payload = append(payload, second[:4]...)
	return base58.Encode(payload)
}

// ToEVMHexAddress converts a TRON base58 address to lowercase 0x hex when
// isTron is true; other inputs are returned trimmed/lowercased as-is.
//
// ToEVMHexAddress 在 TRON 链上把 base58 地址转成小写 0x hex，供合约调用使用。
func ToEVMHexAddress(isTron bool, address string) string {
	trimmed := strings.TrimSpace(address)
	if isTron {
		if parsed, err := tronHexAddress(trimmed); err == nil {
			return strings.ToLower(parsed.Hex())
		}
	}
	return strings.ToLower(trimmed)
}

// FromEVMHexAddress converts a 20-byte 0x hex address to TRON base58 when
// isTron is true; 32-byte pool IDs and non-TRON addresses stay lowercase hex.
//
// FromEVMHexAddress 在 TRON 链上把 20 字节 0x hex 转回 base58 地址，32 字节池 ID 保持小写 hex。
func FromEVMHexAddress(isTron bool, address string) string {
	trimmed := strings.TrimSpace(address)
	if trimmed == "" {
		return ""
	}
	if isTron {
		if strings.EqualFold(trimmed, asset.NativeAddress) {
			return asset.NativeAddress
		}
		raw := strings.TrimPrefix(strings.TrimPrefix(trimmed, "0x"), "0X")
		if len(raw) == common.AddressLength*2 && common.IsHexAddress(trimmed) {
			return TronBase58Address(common.HexToAddress(trimmed))
		}
		if _, err := tronHexAddress(trimmed); err == nil {
			return trimmed
		}
	}
	return strings.ToLower(trimmed)
}
