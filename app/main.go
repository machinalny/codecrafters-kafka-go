package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
)

// Ensures gofmt doesn't remove the "net" and "os" imports in stage 1 (feel free to remove this!)
var _ = net.Listen
var _ = os.Exit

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

func readKafkaBody(conn net.Conn, kafkaMessage KafkaMessage) string {
	bodySize := kafkaMessage.message_size_decoded - 10 // Subtract header size
	body, err := readExact(conn, int(bodySize))
	if err != nil {
		fmt.Println("Unable to read body")
		os.Exit(1)
	}
	return string(body)
}

func readKafkaMessage(conn net.Conn) (KafkaMessage, error) {
	messageSize, err := readExact(conn, 4)
	if err != nil {
		return KafkaMessage{}, err // Return error instead of os.Exit
	}
	messageSizeDecoded := decodeInt32(messageSize)
	fmt.Printf("Received message Size %d\n", messageSizeDecoded)
	return KafkaMessage{
		message_size:         messageSize,
		message_size_decoded: messageSizeDecoded,
		header:               readKafkaHeader(conn),
		body:                 readKafkaBody(conn, KafkaMessage{message_size_decoded: messageSizeDecoded}),
	}, nil

}

func readExact(conn net.Conn, n int) ([]byte, error) {
	buf := make([]byte, n)
	_, err := conn.Read(buf)
	return buf, err
}

func verifyVersion(kafkaMessage KafkaMessage) (KafkaResponseDecoded, error) {
	fmt.Printf("Version received %d\n", kafkaMessage.header.request_api_version_decoded)
	if kafkaMessage.header.request_api_version_decoded > 4 || kafkaMessage.header.request_api_version_decoded < 0 {
		return KafkaResponseDecoded{
			kafkaMessage.message_size_decoded,
			kafkaMessage.header.correlation_id_decoded,
			int16(35),
			[]ApiKey{
				{
					18,
					0,
					4,
				},
				{
					75,
					0,
					0,
				},
			},
			0,
		}, errors.New("unsupported version")
	}
	return KafkaResponseDecoded{
		kafkaMessage.message_size_decoded,
		kafkaMessage.header.correlation_id_decoded,
		int16(0),
		[]ApiKey{
			{
				18,
				0,
				4,
			},
			{
				75,
				0,
				0,
			},
		},
		0,
	}, nil
}

func Server(receivedConn chan net.Conn) {
	conn := <-receivedConn

	for {
		kafkaMessage, err := readKafkaMessage(conn)
		// CLEAR UP READ BUFFER
		_, _ = readExact(conn, int(kafkaMessage.message_size_decoded))
		if err == io.EOF {
			fmt.Println("Client closed connection")
			break
		}
		fmt.Printf("Incoming %+v\n", kafkaMessage)
		kafkaResponse, _ := verifyVersion(kafkaMessage)
		fmt.Println(kafkaResponse)

		fmt.Printf("Response %+v\n", kafkaResponse)
		conn.Write(kafkaResponse.encode().produce())
	}
	conn.Close()
	<-receivedConn
}

func Serve() {
	fmt.Println("Kafka server started!")

	l, err := net.Listen("tcp", "0.0.0.0:9092")
	if err != nil {
		fmt.Println("Failed to bind to port 9092")
		os.Exit(1)
	}

	for {
		conn, err := l.Accept()
		fmt.Println("Accepting connections from " + conn.RemoteAddr().String())
		if err != nil {
			fmt.Println("Error accepting connection: ", err.Error())
			os.Exit(1)
		}
		receivedConn := make(chan net.Conn)
		go Server(receivedConn)
		receivedConn <- conn
		close(receivedConn)
	}

	// if err != nil {
	// 	fmt.Println("Error accepting connection: ", err.Error())
	// 	os.Exit(1)
	// }
}

var exit = make(chan bool)

func main() {

	go Serve()
	<-exit
	fmt.Println("Done")
}
