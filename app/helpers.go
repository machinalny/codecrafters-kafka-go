package main

import (
	"bytes"
	"encoding/binary"
)

func decodeInt32(bytes []byte) int32 {
	return int32(binary.BigEndian.Uint32(bytes))
}

func decodeInt16(bytes []byte) int16 {
	return int16(binary.BigEndian.Uint16(bytes))
}

func encodeInt16(value int16) []byte {
	buf := make([]byte, 2)

	binary.BigEndian.PutUint16(buf, uint16(value))
	return buf
}

func encodeInt32(value int32) []byte {
	buf := make([]byte, 4)
	binary.BigEndian.PutUint32(buf, uint32(value))
	return buf
}

func writeVarint(value int) []byte {
	buf := make([]byte, binary.MaxVarintLen64)
	n := binary.PutUvarint(buf, uint64(value))
	return buf[:n]
}

func readVarint(data []byte) (int64, int, error) {
    reader := bytes.NewReader(data)
    value, err := binary.ReadUvarint(reader)
    if err != nil {
        return 0, 0, err
    }
    bytesRead := len(data) - reader.Len()
    return int64(value), bytesRead, nil
}