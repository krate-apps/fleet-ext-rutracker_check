package main

import (
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
)

// torrentInfoHash returns the uppercase infohash for a bencoded .torrent payload.
func torrentInfoHash(data []byte) (string, error) {
	info, err := extractInfoDict(data)
	if err != nil {
		return "", err
	}
	sum := sha1.Sum(info)
	return strings.ToUpper(hex.EncodeToString(sum[:])), nil
}

func extractInfoDict(data []byte) ([]byte, error) {
	if len(data) == 0 || data[0] != 'd' {
		return nil, fmt.Errorf("not a torrent dictionary")
	}
	i := 1
	for i < len(data) {
		if data[i] == 'e' {
			return nil, fmt.Errorf("missing info dict")
		}
		key, next, err := decodeString(data, i)
		if err != nil {
			return nil, err
		}
		i = next
		if string(key) == "info" {
			start := i
			end, err := skipValue(data, i)
			if err != nil {
				return nil, err
			}
			return data[start:end], nil
		}
		i, err = skipValue(data, i)
		if err != nil {
			return nil, err
		}
	}
	return nil, fmt.Errorf("missing info dict")
}

func decodeString(data []byte, i int) ([]byte, int, error) {
	colon := i
	for colon < len(data) && data[colon] >= '0' && data[colon] <= '9' {
		colon++
	}
	if colon == i || colon >= len(data) || data[colon] != ':' {
		return nil, 0, fmt.Errorf("bad string at %d", i)
	}
	n, err := strconv.Atoi(string(data[i:colon]))
	if err != nil || n < 0 {
		return nil, 0, fmt.Errorf("bad string length")
	}
	start := colon + 1
	end := start + n
	if end > len(data) {
		return nil, 0, fmt.Errorf("string overflow")
	}
	return data[start:end], end, nil
}

func skipValue(data []byte, i int) (int, error) {
	if i >= len(data) {
		return 0, fmt.Errorf("truncated bencode")
	}
	switch data[i] {
	case 'i':
		j := i + 1
		for j < len(data) && data[j] != 'e' {
			j++
		}
		if j >= len(data) {
			return 0, fmt.Errorf("bad int")
		}
		return j + 1, nil
	case 'l', 'd':
		j := i + 1
		for j < len(data) && data[j] != 'e' {
			var err error
			j, err = skipValue(data, j)
			if err != nil {
				return 0, err
			}
		}
		if j >= len(data) {
			return 0, fmt.Errorf("bad list/dict")
		}
		return j + 1, nil
	default:
		if data[i] >= '0' && data[i] <= '9' {
			_, next, err := decodeString(data, i)
			return next, err
		}
		return 0, fmt.Errorf("bad bencode type %q", data[i])
	}
}
