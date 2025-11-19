package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"net"
)

func readExact(conn net.Conn, n int) ([]byte, error) {
	buf := make([]byte, n)
	_, err := conn.Read(buf)
	return buf, err
}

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

func writeKafkaVarint(value int) []byte {
	buf := make([]byte, binary.MaxVarintLen64)
	n := binary.PutUvarint(buf, uint64(value))
	return buf[:n]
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

func readKafkaRequestHeader(conn net.Conn) KafkaRequestHeader {
	apiKeyBytes, _ := readExact(conn, 2)
	apiVersionBytes, _ := readExact(conn, 2)
	correlationIdBytes, _ := readExact(conn, 4)

	apiKeyDecoded := decodeInt16(apiKeyBytes)
	apiVersionDecoded := decodeInt16(apiVersionBytes)
	correlationIdDecoded := decodeInt32(correlationIdBytes)
	fmt.Printf("Received Kafka request - ApiKey: %d, ApiVersion: %d, CorrelationId: %d\n", apiKeyDecoded, apiVersionDecoded, correlationIdDecoded)

	clientIdLengthBytes, _ := readExact(conn, 1)
	clientIdLength, _, _ := readKafkaVarint(clientIdLengthBytes)
	fmt.Printf("ClientId length: %d\n", clientIdLength)
	if clientIdLength == 0 {
		// Empty client ID
		return KafkaRequestHeader{
			ApiKey:        apiKeyDecoded,
			ApiVersion:    apiVersionDecoded,
			CorrelationId: correlationIdDecoded,
			ClientId:      "",
		}
	}
	clientIdBytes, _ := readExact(conn, int(clientIdLength-1)) // -1 for length encoding
	clientId := string(clientIdBytes)

	// Read TAG_BUFFER (assuming it's a single byte for simplicity)
	_, _ = readExact(conn, 1)

	return KafkaRequestHeader{
		ApiKey:        apiKeyDecoded,
		ApiVersion:    apiVersionDecoded,
		CorrelationId: correlationIdDecoded,
		ClientId:      clientId,
	}
}

func readApiVersionsRequest(conn net.Conn, header KafkaRequestHeader) ApiVersionsRequest {
	clientSoftwareVersionLengthBytes, _ := readExact(conn, 1)
	clientSoftwareVersionLength, _, _ := readKafkaVarint(clientSoftwareVersionLengthBytes)
	clientSoftwareVersionBytes, _ := readExact(conn, int(clientSoftwareVersionLength-1)) // -1 for length encoding
	clientSoftwareVersion := string(clientSoftwareVersionBytes)

	// Read TAG_BUFFER (assuming it's a single byte for simplicity)
	_, _ = readExact(conn, 1)

	return ApiVersionsRequest{
		BaseRequest: BaseRequest{
			Header: header,
		},
		ClientId:              header.ClientId,
		ClientSoftwareVersion: clientSoftwareVersion,
	}
}

func readTopic(conn net.Conn) string {
	topicNameLengthBytes, _ := readExact(conn, 1)
	topicNameLength, _, _ := readKafkaVarint(topicNameLengthBytes)
	bodyBytes, _ := readExact(conn, int(topicNameLength-1)) // -1 for length encoding
	return string(bodyBytes)
}

func readDescribeTopicPartitionsRequest(conn net.Conn, header KafkaRequestHeader) DescribeTopicPartitionsRequest {
	topicArrayLengthBytes, _ := readExact(conn, 1)
	topicArrayLength, _, _ := readKafkaVarint(topicArrayLengthBytes)

	var topics []string
	for i := 0; i < int(topicArrayLength-1); i++ { // -1 for length encoding
		topic := readTopic(conn)
		topics = append(topics, topic)
		// Read TAG_BUFFER (assuming it's a single byte for simplicity)
		_, _ = readExact(conn, 1)
	}
	ResponsePartitionLimitBytes, _ := readExact(conn, 4)
	responsePartitionLimit := decodeInt32(ResponsePartitionLimitBytes)
	cursorBytes, _ := readExact(conn, 1)
	_, _ = readExact(conn, 1) // Read TAG_BUFFER
	// For simplicity, assuming no additional fields in this request
	return DescribeTopicPartitionsRequest{
		BaseRequest: BaseRequest{
			Header: header,
		},
		Topics:                 topics,
		ResponsePartitionLimit: responsePartitionLimit,
		NextCursor:             cursorBytes[0],
	}
}

func readKafkaRequest(conn net.Conn, header KafkaRequestHeader) KafkaRequest {
	switch header.ApiKey {
	case 18:
		return readApiVersionsRequest(conn, header)
	case 75:
		return readDescribeTopicPartitionsRequest(conn, header)
	default:
		return NoopKafkaRequest{
			BaseRequest: BaseRequest{
				Header: header,
			},
		}
	}

}
