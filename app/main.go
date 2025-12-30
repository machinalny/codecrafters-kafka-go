package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"

	"github.com/google/uuid"
)

// Ensures gofmt doesn't remove the "net" and "os" imports in stage 1 (feel free to remove this!)
var _ = net.Listen
var _ = os.Exit

const BASE_PATH = "/tmp/kraft-combined-logs/"
const CLUSTER_METADATA_LOG_FILE_PATH = BASE_PATH + "__cluster_metadata-0/00000000000000000000.log"

var Topics TopicsMap = make(TopicsMap)
var TopicsId TopicsIdMap = make(TopicsIdMap)
var TopicRecords TopicRecordsMap = make(TopicRecordsMap)

func loadClusterMetadataLog(path string) ([]RecordBatch, []byte, error) {
	fmt.Printf("loadClusterMetadataLog > Parsing %s\n", path)
	clusterMetadataLogFileReadBuffer, err := os.ReadFile(path)
	if err != nil {
		fmt.Printf("Error reading file %s: %v\n", path, err)
		return nil, nil, err
	}
	partitions, err := parseClusterMetadataLog(clusterMetadataLogFileReadBuffer)
	if err != nil {
		fmt.Printf("Error parsing cluster metadata log %s: %v\n", path, err)
		return nil, nil, err
	}
	return partitions, clusterMetadataLogFileReadBuffer, nil
}

func extractTopicsFromClusterMetadataLog() (TopicsMap, TopicsIdMap, TopicRecordsMap, error) {
	recordBatches, _, err := loadClusterMetadataLog(CLUSTER_METADATA_LOG_FILE_PATH)
	if err != nil {
		return nil, nil, nil, err
	}
	topicsMap := make(TopicsMap)
	topicsIdMap := make(TopicsIdMap)
	topicRecordsMap := make(TopicRecordsMap)
	for _, recordBatch := range recordBatches {
		var topic Topic = Topic{}
		var partitions []Partition = []Partition{}
		// One record batch can contain multiple records, one topic and multiple partitions assigned to that topic
		for _, record := range recordBatch.Records {
			value, ok := record.Value.(TopicRecord)
			if ok {
				topic = Topic{
					TopicName:       value.TopicName,
					TopicID:         value.TopicId,
					PartitionsArray: []Partition{},
				}
			}
			partitionValue, ok := record.Value.(PartitionRecord)
			if ok {
				partition := Partition{
					ParitionIndex: partitionValue.ParitionId,
				}
				partitions = append(partitions, partition)
			}
		}
		// if no topic found, continue
		if topic.TopicName == "" {
			continue
		}
		topic.PartitionsArray = partitions
		topicsMap[topic.TopicName] = topic
		topicsIdMap[topic.TopicID] = topic
		// Read topic records from each partition log file
		for _, partition := range partitions {
			_, rawMetadatafile, err := loadClusterMetadataLog(BASE_PATH + topic.TopicName + "-" + strconv.Itoa(int(partition.ParitionIndex)) + "/00000000000000000000.log")

			if err != nil {
				fmt.Printf("Error loading topic log for topic %s: %v\n", topic.TopicName, err)
				continue
			}
			topicRecordsMap[topic.TopicID] = append(topicRecordsMap[topic.TopicID], rawMetadatafile)
		}
	}
	return topicsMap, topicsIdMap, topicRecordsMap, nil
}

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
				{
					1,
					0,
					16,
				},
				{
					0,
					0,
					11,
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
			{
				1,
				0,
				16,
			},
			{
				0,
				0,
				11,
			},
		},
		ThrottleTimeMs: 0,
	}, nil
}

func listParitions(describeTopicParitions DescribeTopicPartitionsRequest) (DescribeTopicPartitions, error) {
	var responseTopics []Topic
	var errorCode int16 = 0
	for _, topic := range describeTopicParitions.Topics {
		if t, ok := Topics[topic]; ok {
			fmt.Printf("Requested topic partitions for topic: %s\n", topic)
			topics := []Topic{t}
			// Add in reverse order to preserve order in response WTF
			responseTopics = append(topics, responseTopics...)
			// responseTopics = append(responseTopics, topics...)
			continue
		}
		errorCode = 3
		fmt.Printf("ERROR: Requested topic partitions for topic: %s\n", topic)
		responseTopics = append(responseTopics, Topic{
			TopicName:                 topic,
			ErrorCode:                 3, // Unknown Topic or Partition
			TopicID:                   uuid.UUID{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
			IsInternal:                false,
			PartitionsArray:           []Partition{},
			TopicAuthorizedOperations: 0})
	}
	// For simplicity, we return an empty response here.
	return DescribeTopicPartitions{
		BaseResponse: BaseResponse{
			CorrelationId: describeTopicParitions.Header.CorrelationId,
			ErrorCode:     errorCode,
		},
		Topics:     responseTopics,
		NextCursor: 0xff,
	}, nil
}

func fetch(fetchRequest FetchRequest) (Fetch, error) {
	var responseTopics []FetchResponse
	var errorCode int16 = 0
	for _, topic := range fetchRequest.Topics {
		if _, ok := TopicsId[topic.TopicId]; ok {
			fmt.Printf("Requested topic partitions for topic: %v\n", topic)
			recordsBatch := TopicRecords[topic.TopicId]
			var records []byte = []byte{}
			var totalRecordsLength int32 = 0
			for _, recordBatch := range recordsBatch {
				fmt.Printf("Adding record batch for topic %v: %+v\n", topic.TopicId, recordBatch)
				records = append(records, recordBatch...)
				// totalRecordsLength += int32(len(recordBatch))
			}
			responseTopics = append(responseTopics, FetchResponse{
				TopicID: topic.TopicId,
				Partitions: []FetchPartition{
					{
						PartitionIndex:     0,
						ErrorCode:          0,
						Records:            records,
						RecordsBatchLength: totalRecordsLength,
					},
				},
			})
			continue
		}
		errorCode = 100
		fmt.Printf("ERROR: Requested topic partitions for topic: %v\n", topic)
		responseTopics = append(responseTopics, FetchResponse{
			TopicID: topic.TopicId,
			Partitions: []FetchPartition{
				{
					PartitionIndex: 0,
					ErrorCode:      errorCode,
				},
			},
		})
	}
	return Fetch{
		BaseResponse: BaseResponse{
			CorrelationId: fetchRequest.Header.CorrelationId,
			ErrorCode:     0,
		},
		ThrottleTimeMs: 0,
		SessionId:      0,
		Responses:      responseTopics,
	}, nil

}

func produceToLogFile(topic ProduceTopic, partition ProducePartition) error {
	path := fmt.Sprintf(BASE_PATH + "/%s-%d/00000000000000000000.log", topic.TopicName, partition.PartitionIndex)
	fmt.Printf("writeTopicLogFile > Writing to log file: %s\n", path)
	os.MkdirAll(fmt.Sprintf(BASE_PATH+"/%s-%d", topic.TopicName, partition.PartitionIndex), os.ModePerm)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		fmt.Printf("Error opening log file %s: %v\n", path, err)	
		return err
	}
	defer f.Close()
	_, err = f.Write(partition.Records)
	if err != nil {
		fmt.Printf("Error writing to log file %s: %v\n", path, err)
		return err
	}
	return nil
}

func produce(produceRequest ProduceRequest) (ProduceResponse, error) {
	invalidTopicOrPartition := false
	// If topic exists and partition index matches requested partition index, it's valid
	var produceTopicResponses []ProduceTopicResponse = []ProduceTopicResponse{}
	for _, topic := range produceRequest.Topics {
		if t, ok := Topics[topic.TopicName]; ok {
		var producePartitionResponses []ProducePartitionResponse = []ProducePartitionResponse{}
			for _, partition := range topic.Partitions {
				validPartition := false
				for _, p := range t.PartitionsArray {
					if p.ParitionIndex == partition.PartitionIndex {
						validPartition = true
						produceToLogFile(topic, partition)
						producePartitionResponses = append(producePartitionResponses, ProducePartitionResponse{
							PartitionIndex: partition.PartitionIndex,
							ErrorCode:      0,
							BaseOffset:     0,  // Dummy offset
							LogAppendTime:  -1, // Dummy log append time
							LogStartOffset: 0,  // Dummy log start offset
						})
					}
				}
				if !validPartition {
					invalidTopicOrPartition = true
					producePartitionResponses = append(producePartitionResponses, ProducePartitionResponse{
						PartitionIndex: partition.PartitionIndex,
						ErrorCode:      3, // Unknown Topic or Partition
						BaseOffset:     -1, // Dummy offset
						LogAppendTime:  -1, // Dummy log append time
						LogStartOffset: -1, // Dummy log start offset
					})
					break
				}
			}
			produceTopicResponses = append(produceTopicResponses, ProduceTopicResponse{
				TopicName:  topic.TopicName,
				Partitions: producePartitionResponses,
			})
			continue
		}
		invalidTopicOrPartition = true
	}

	if invalidTopicOrPartition {
		return ProduceResponse{
			BaseResponse: BaseResponse{
				CorrelationId: produceRequest.Header.CorrelationId,
				ErrorCode:     0,
			},
			Responses: []ProduceTopicResponse{
			{
				TopicName: produceRequest.Topics[0].TopicName,
				Partitions: []ProducePartitionResponse{
					{
						PartitionIndex: produceRequest.Topics[0].Partitions[0].PartitionIndex,
						ErrorCode:      3, // Unknown Topic or Partition
						BaseOffset:     -1, // Dummy offset
						LogAppendTime:  -1, // Dummy log append time
						LogStartOffset: -1, // Dummy log start offset
					},
				},
			},
		},
		}, nil
	}

	return ProduceResponse{
		BaseResponse: BaseResponse{
			CorrelationId: produceRequest.Header.CorrelationId,
			ErrorCode:     0,
		},
		Responses: produceTopicResponses,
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
	case FetchRequest:
		fmt.Println("Processing FetchRequest")
		kafkaResponse, _ := fetch(k)
		fmt.Printf("Response %+v\n", kafkaResponse)
		fmt.Printf("Response %+v\n", kafkaResponse.Encode())
		conn.Write(kafkaResponse.Encode())
	case ProduceRequest:
		fmt.Println("Processing ProduceRequest")
		kafkaResponse, _ := produce(k)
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
	Topics, TopicsId, TopicRecords, _ = extractTopicsFromClusterMetadataLog()
	fmt.Printf("Extracted topics: %+v\n", Topics)
	fmt.Printf("Extracted topics by ID: %+v\n", TopicsId)
	fmt.Printf("Extracted topic records: %+v\n", TopicRecords)
	go Serve()
	<-exit
	fmt.Println("Done")
}
