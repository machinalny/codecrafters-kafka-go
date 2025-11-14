package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
)

// Ensures gofmt doesn't remove the "net" and "os" imports in stage 1 (feel free to remove this!)
var _ = net.Listen
var _ = os.Exit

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

func readKafkaHeader(conn net.Conn) KafkaHeader {
	requestApiKey, err := readExact(conn, 2)
	if err != nil {
		fmt.Println("Unable to read requestApiKey")
		os.Exit(1)
	}
	requestApiKeyDecoded := decodeInt16(requestApiKey)
	requestApiVersion, err := readExact(conn, 2)
	if err != nil {
		fmt.Println("Unable to read requestApiVersion")
		os.Exit(1)
	}
	requestApiVersionDecoded := decodeInt16(requestApiVersion)
	correlationId, err := readExact(conn, 4)
	if err != nil {
		fmt.Println("Unable to read correlationId")
		os.Exit(1)
	}
	correlationIdDecoded := decodeInt32(correlationId)
	return KafkaHeader{
		request_api_key_int_16:      requestApiKey,
		request_api_key_decoded:     requestApiKeyDecoded,
		request_api_version_int_16:  requestApiVersion,
		request_api_version_decoded: requestApiVersionDecoded,
		correlation_id_int_32:       correlationId,
		correlation_id_decoded:      correlationIdDecoded,
		client_id:                   "",
		tab_buffer:                  "",
	}
}

func readKafkaMessage(conn net.Conn) KafkaMessage {
	messageSize, err := readExact(conn, 4)
	if err != nil {
		fmt.Println("Unable to read messageSize")
		os.Exit(1)
	}
	messageSizeDecoded := decodeInt32(messageSize)
	return KafkaMessage{
		message_size:         messageSize,
		message_size_decoded: messageSizeDecoded,
		header:               readKafkaHeader(conn),
		body:                 "",
	}

}

func readExact(conn net.Conn, n int) ([]byte, error) {
	buf := make([]byte, n)
	_, err := conn.Read(buf)
	return buf, err
}

func verifyVersion(kafkaMessage KafkaMessage) (KafkaResponse, error) {
	if kafkaMessage.header.request_api_version_decoded > 4 || kafkaMessage.header.request_api_version_decoded < 0 {
		return KafkaResponse{
			kafkaMessage.message_size,
			kafkaMessage.message_size_decoded,
			kafkaMessage.header.correlation_id_int_32,
			kafkaMessage.header.correlation_id_decoded,
			encodeInt16(35),
			int16(35),
		}, errors.New("unsupported version")
	}
	return KafkaResponse{
		kafkaMessage.message_size,
		kafkaMessage.message_size_decoded,
		kafkaMessage.header.correlation_id_int_32,
		kafkaMessage.header.correlation_id_decoded,
		encodeInt16(0),
		int16(0),
	}, nil
}

func main() {
	// You can use print statements as follows for debugging, they'll be visible when running tests.
	fmt.Println("Logs from your program will appear here!")

	// TODO: Uncomment the code below to pass the first stage

	l, err := net.Listen("tcp", "0.0.0.0:9092")
	if err != nil {
		fmt.Println("Failed to bind to port 9092")
		os.Exit(1)
	}
	connection, err := l.Accept()
	if err != nil {
		fmt.Println("Error accepting connection: ", err.Error())
		os.Exit(1)
	}
	kafkaMessage := readKafkaMessage(connection)
	fmt.Println(kafkaMessage)
	kafkaResponse, _ := verifyVersion(kafkaMessage)
	connection.Write(kafkaResponse.produce())

}
