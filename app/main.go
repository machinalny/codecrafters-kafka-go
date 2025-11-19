package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"

	"github.com/google/uuid"
)

// Ensures gofmt doesn't remove the "net" and "os" imports in stage 1 (feel free to remove this!)
var _ = net.Listen
var _ = os.Exit

func verifyVersion(apiVersionRequest ApiVersionsRequest) (ApiVersionsResponseV4, error) {
	fmt.Printf("Version received %d\n", apiVersionRequest.Header.ApiVersion)
	if apiVersionRequest.Header.ApiVersion > 4 || apiVersionRequest.Header.ApiVersion < 0 {
		return ApiVersionsResponseV4{
			BaseResponse: BaseResponse{
				CorrelationId: apiVersionRequest.Header.CorrelationId,
				ErrorCode:     35,
			},
			ApiKeys: []ApiKey{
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
			ThrottleTimeMs: 0,
		}, errors.New("unsupported version")
	}
	return ApiVersionsResponseV4{
		BaseResponse: BaseResponse{
			CorrelationId: apiVersionRequest.Header.CorrelationId,
			ErrorCode:     0,
		},
		ApiKeys: []ApiKey{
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
		ThrottleTimeMs: 0,
	}, nil
}

func listParitions(describeTopicParitions DescribeTopicPartitionsRequest) (DescribeTopicPartitions, error) {
	var responseTopics []Topic
	for _, topic := range describeTopicParitions.Topics {
		fmt.Printf("Requested topic partitions for topic: %s\n", topic)
		responseTopics = append(responseTopics, Topic{
			TopicName:                 topic,
			ErrorCode:                 3, // Unknown Topic or Partition
			TopicID:                   uuid.UUID{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
			IsInternal:                false,
			PartitionsArray:           0,
			TopicAuthorizedOperations: 0})
	}
	// For simplicity, we return an empty response here.
	return DescribeTopicPartitions{
		BaseResponse: BaseResponse{
			CorrelationId: describeTopicParitions.Header.CorrelationId,
			ErrorCode:     3,
		},
		Topics:     responseTopics,
		NextCursor: 0xff,
	}, nil
}

func processKafkaRequest(kafkaRequest KafkaRequest, conn net.Conn) {
	switch k := kafkaRequest.(type) {
	case ApiVersionsRequest:
		fmt.Println("Processing ApiVersionsRequest")
		kafkaResponse, _ := verifyVersion(k)
		fmt.Printf("Response %+v\n", kafkaResponse)
		fmt.Printf("Response %+v\n", kafkaResponse.Encode())
		conn.Write(kafkaResponse.Encode())
	case DescribeTopicPartitionsRequest:
		fmt.Println("Processing DescribeTopicPartitionsRequest")
		kafkaResponse, _ := listParitions(k)
		fmt.Printf("Response %+v\n", kafkaResponse)
		fmt.Printf("Response %+v\n", kafkaResponse.Encode())
		conn.Write(kafkaResponse.Encode())
	default:
		fmt.Println("Unknown Kafka request type")
	}
}

func Server(receivedConn chan net.Conn) {
	conn := <-receivedConn

	for {
		messageSize, err := readExact(conn, 4)
		if err == io.EOF {
			fmt.Println("Client closed connection")
			break
		}
		kafkaHeader := readKafkaRequestHeader(conn)
		kafkaMessage := readKafkaRequest(conn, kafkaHeader)
		processKafkaRequest(kafkaMessage, conn)
		// Clear buffer
		_, _ = readExact(conn, int(decodeInt32(messageSize)))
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
