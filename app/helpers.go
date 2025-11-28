package main

import (
	"bytes"
	"encoding/binary"
	"net"
)

func readExact(conn net.Conn, n int) ([]byte, error) {
	buf := make([]byte, n)
	_, err := conn.Read(buf)
	return buf, err
}

func decodeInt64(bytes []byte) int64 {
	return int64(binary.BigEndian.Uint64(bytes))
}

func decodeInt32(bytes []byte) int32 {
	return int32(binary.BigEndian.Uint32(bytes))
}

func decodeInt16(bytes []byte) int16 {
	return int16(binary.BigEndian.Uint16(bytes))
}

func decodeInt8(bytes byte) int8 {
	return int8(bytes)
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

func encodeInt64(value int64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, uint64(value))
	return buf
}

func writeKafkaVarint(value int) []byte {
	buf := make([]byte, binary.MaxVarintLen64)
	n := binary.PutUvarint(buf, uint64(value))
	return buf[:n]
}

func readSignedVarint(data []byte) (int64, int, error) {
	reader := bytes.NewReader(data)
	value, err := binary.ReadVarint(reader)
	if err != nil {
		return 0, 0, err
	}
	bytesRead := len(data) - reader.Len()
	return value, bytesRead, nil
}

func readKafkaVarint(data []byte) (int64, int, error) {
	reader := bytes.NewReader(data)
	value, err := binary.ReadUvarint(reader)
	if err != nil {
		return 0, 0, err
	}
	bytesRead := len(data) - reader.Len()
	return int64(value), bytesRead, nil
}

func writeKafkaString(value string) []byte {
	var buf bytes.Buffer
	buf.Write(writeKafkaVarint(len(value) + 1)) // +1 for the length encoding
	buf.WriteString(value)
	return buf.Bytes()
}

