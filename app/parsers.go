package main

import (
	"fmt"
	"net"

	"github.com/google/uuid"
)

func readKafkaRequestHeader(conn net.Conn) KafkaRequestHeader {
	apiKeyBytes, _ := readExact(conn, 2)
	apiVersionBytes, _ := readExact(conn, 2)
	correlationIdBytes, _ := readExact(conn, 4)

	apiKeyDecoded := decodeInt16(apiKeyBytes)
	apiVersionDecoded := decodeInt16(apiVersionBytes)
	correlationIdDecoded := decodeInt32(correlationIdBytes)
	fmt.Printf("Received Kafka request - ApiKey: %d, ApiVersion: %d, CorrelationId: %d\n", apiKeyDecoded, apiVersionDecoded, correlationIdDecoded)

	clientIdLengthBytes, _ := readExact(conn, 2)
	clientIdLength := decodeInt16(clientIdLengthBytes)
	clientIdBytes, _ := readExact(conn, int(clientIdLength)) // -1 for length encoding
	clientId := string(clientIdBytes)
	fmt.Printf("ClientId: %s\n", clientId)
	// Read TAG_BUFFER (assuming it's a single byte for simplicity)
	_, _ = readExact(conn, 1)
	fmt.Printf("Finished reading Kafka request header\n")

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

func readFetchPartition(conn net.Conn) FetchPartitionRequest {
	partitionBytes, _ := readExact(conn, 4)
	partition := decodeInt32(partitionBytes)
	currentLeaderEpochBytes, _ := readExact(conn, 4)
	currentLeaderEpoch := decodeInt32(currentLeaderEpochBytes)
	fetchOffsetBytes, _ := readExact(conn, 8)
	fetchOffset := decodeInt64(fetchOffsetBytes)
	lastFetchedEpochBytes, _ := readExact(conn, 4)
	lastFetchedEpoch := decodeInt32(lastFetchedEpochBytes)
	logStartOffsetBytes, _ := readExact(conn, 8)
	logStartOffset := decodeInt64(logStartOffsetBytes)
	partitionMaxBytesBytes, _ := readExact(conn, 4)
	partitionMaxBytes := decodeInt32(partitionMaxBytesBytes)
	return FetchPartitionRequest{
		Partition:          partition,
		CurrentLeaderEpoch: currentLeaderEpoch,
		FetchOffset:        fetchOffset,
		LastFetchedEpoch:   lastFetchedEpoch,
		LogStartOffset:     logStartOffset,
		PartitionMaxBytes:  partitionMaxBytes,
	}
}

func readFetchPartitions(conn net.Conn) []FetchPartitionRequest {
	topicArrayLengthBytes, _ := readExact(conn, 1)
	topicArrayLength, _, _ := readKafkaVarint(topicArrayLengthBytes)
	var fetchPartitions []FetchPartitionRequest
	for i := 0; i < int(topicArrayLength-1); i++ { // -1 for length encoding
		fetchPartition := readFetchPartition(conn)
		fetchPartitions = append(fetchPartitions, fetchPartition)
		// Read TAG_BUFFER (assuming it's a single byte for simplicity)
		_, _ = readExact(conn, 1)
	}
	return fetchPartitions
}

func readFethTopic(conn net.Conn) FetchTopic {
	topicUuidBytes, _ := readExact(conn, 16)
	topicUuid, _ := uuid.FromBytes(topicUuidBytes)
	return FetchTopic{
		TopicId:    topicUuid,
		Partitions: readFetchPartitions(conn),
	}

}

func readFetchRequest(conn net.Conn, header KafkaRequestHeader) FetchRequest {
	maxWaitBytes, _ := readExact(conn, 4)
	maxWaitMs := decodeInt32(maxWaitBytes)
	minBytesBytes, _ := readExact(conn, 4)
	minBytes := decodeInt32(minBytesBytes)
	maxBytesBytes, _ := readExact(conn, 4)
	maxBytes := decodeInt32(maxBytesBytes)
	isolationLevelBytes, _ := readExact(conn, 1)
	isolationLevel := decodeInt8(isolationLevelBytes[0])
	sessionIdBytes, _ := readExact(conn, 4)
	sessionId := decodeInt32(sessionIdBytes)
	sessionEpochBytes, _ := readExact(conn, 4)
	sessionEpoch := decodeInt32(sessionEpochBytes)

	topicArrayLengthBytes, _ := readExact(conn, 1)
	topicArrayLength, _, _ := readKafkaVarint(topicArrayLengthBytes)

	var topics []FetchTopic
	for i := 0; i < int(topicArrayLength-1); i++ { // -1 for length encoding
		topic := readFethTopic(conn)
		topics = append(topics, topic)
		// Read TAG_BUFFER (assuming it's a single byte for simplicity)
		_, _ = readExact(conn, 1)
	}
	return FetchRequest{
		BaseRequest: BaseRequest{
			Header: header,
		},
		MaxWaitMs:      maxWaitMs,
		MinBytes:       minBytes,
		MaxBytes:       maxBytes,
		IsolationLevel: isolationLevel,
		SessionId:      sessionId,
		SessionEpoch:   sessionEpoch,
		Topics:         topics,
	}
}

func readProduceTopic(conn net.Conn) (ProduceTopic) {
	topicNameLengthBytes, _ := readExact(conn, 1)
	topicNameLength, _, _ := readKafkaVarint(topicNameLengthBytes)
	topicNameBytes, _ := readExact(conn, int(topicNameLength-1)) // -1 for length encoding
	topicName := string(topicNameBytes)
	fmt.Printf("ProduceTopic name: %s\n", topicName)
	partitionArrayLengthBytes, _ := readExact(conn, 1)
	partitionArrayLength, _, _ := readKafkaVarint(partitionArrayLengthBytes)
	fmt.Printf("ProduceTopic partition array length: %d\n", partitionArrayLength)
	var partitions []ProducePartition
	for i := 0; i < int(partitionArrayLength-1); i++ { // -1 for length encoding
		partitionBytes, _ := readExact(conn, 4)
		partitionIndex := decodeInt32(partitionBytes)
		recordBatchSizeBytes, _ := readExact(conn, 1)
		recordBatchSize, _, _:= readKafkaVarint(recordBatchSizeBytes)
		batch, _ := readExact(conn, int(recordBatchSize)) 
		// For simplicity, not implementing RecordBatch parsing
		partitions = append(partitions, ProducePartition{
			PartitionIndex: partitionIndex,
			Records:        batch,
		})
		// Read TAG_BUFFER (assuming it's a single byte for simplicity)
		_, _ = readExact(conn, 1)
	}
	return ProduceTopic{
		TopicName:  topicName,
		Partitions: partitions,
	}
}

func readProduceRequest(conn net.Conn, header KafkaRequestHeader) ProduceRequest {
	fmt.Printf("Reading ProduceRequest\n")
	transactionalId, _ := readExact(conn, 1)
	transactionalIdStr := ""
	if transactionalId[0] == 0x00 {
		transactionalId = []byte{}
	} else {
		transactionalIdLength, _, _ := readKafkaVarint(transactionalId)
		transactionalIdStrBytes, _ := readExact(conn, int(transactionalIdLength-1)) // -1 for length encoding
		transactionalIdStr = string(transactionalIdStrBytes)
	}
	acksBytes, _ := readExact(conn, 2)
	acks := decodeInt16(acksBytes)
	timeoutMsBytes, _ := readExact(conn, 4)
	timeoutMs := decodeInt32(timeoutMsBytes)
	topicArrayLengthBytes, _ := readExact(conn, 1)
	topicArrayLength, _, _ := readKafkaVarint(topicArrayLengthBytes)
	fmt.Printf("ProduceRequest topic array length: %d\n", topicArrayLength)
	var topics []ProduceTopic
	for i := 0; i < int(topicArrayLength-1); i++ { // -1 for length encoding
		topic := readProduceTopic(conn, )
		topics = append(topics, topic)
		// Read TAG_BUFFER (assuming it's a single byte for simplicity)
		_, _ = readExact(conn, 1)
	}
		// Read TAG_BUFFER (assuming it's a single byte for simplicity)
	_, _ = readExact(conn, 1)
	fmt.Printf("Finished reading ProduceRequest\n")
	// For simplicity, not implementing ProduceRequest parsing
	return ProduceRequest{
		BaseRequest: BaseRequest{
			Header: header,
		},
		TransactionalId: transactionalIdStr,
		Acks:            acks,
		TimeoutMs:       timeoutMs,
		Topics:          topics,
	}
}

func readKafkaRequest(conn net.Conn, header KafkaRequestHeader) KafkaRequest {
	fmt.Printf("Reading Kafka request for ApiKey: %d\n", header.ApiKey)
	switch header.ApiKey {
	case 0:
		return readProduceRequest(conn, header)
	case 1:
		return readFetchRequest(conn, header)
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

func parseRecordValue(data []byte, valueLenght int) (Value, error) {
	frameVersion := int8(data[0])
	valueType := int8(data[1])
	version := int8(data[2])
	offset := 3
	switch valueType {
	case 12: // FeatureLevelRecord
		nameLength, nameBytesRead, _ := readKafkaVarint(data[offset:])
		offset += nameBytesRead
		nameBytes := data[offset : offset+int(nameLength)-1]
		name := string(nameBytes)
		offset += int(nameLength) - 1
		featureLevelBytes := data[offset : offset+2]
		featureLevel := decodeInt16(featureLevelBytes)
		offset += 2
		taggedBytes := data[offset:]
		taggedFieldsCount, bytesRead, _ := readKafkaVarint(taggedBytes)
		offset += bytesRead
		featureLevelRecord := FeatureLevelRecord{
			FrameVersion:      frameVersion,
			Type:              valueType,
			Version:           version,
			Name:              name,
			FeatureLevel:      featureLevel,
			TaggedFieldsCount: int(taggedFieldsCount),
		}
		return featureLevelRecord, nil
	case 2:
		nameLength, nameBytesRead, _ := readKafkaVarint(data[offset:])
		offset += nameBytesRead
		nameBytes := data[offset : offset+int(nameLength)-1]
		name := string(nameBytes)
		offset += int(nameLength) - 1
		topicUuidBytes := data[offset : offset+16]
		topicUuid, _ := uuid.FromBytes(topicUuidBytes)
		offset += 16
		taggedBytes := data[offset:]
		taggedFieldsCount, bytesRead, _ := readKafkaVarint(taggedBytes)
		offset += bytesRead
		topicRecord := TopicRecord{
			FrameVersion:      frameVersion,
			Type:              valueType,
			Version:           version,
			TopicName:         name,
			TopicId:           topicUuid,
			TaggedFieldsCount: int(taggedFieldsCount),
		}
		return topicRecord, nil
	case 3:
		paritionIdBytes := data[offset : offset+4]
		paritionId := decodeInt32(paritionIdBytes)
		offset += 4
		topicUuidBytes := data[offset : offset+16]
		topicUuid, _ := uuid.FromBytes(topicUuidBytes)
		offset += 16
		lenghtOfReplicaArrayBytes := data[offset : offset+1]
		lenghtOfReplicaArray, _, _ := readKafkaVarint(lenghtOfReplicaArrayBytes)
		offset += 1
		var replicaArray []int32
		if lenghtOfReplicaArray > 1 {
			replicaArrayBytes := data[offset : offset+int((lenghtOfReplicaArray-1)*4)]
			for i := 0; i < int(lenghtOfReplicaArray-1); i++ {
				replicaIdBytes := replicaArrayBytes[i*4 : (i+1)*4]
				replicaId := decodeInt32(replicaIdBytes)
				replicaArray = append(replicaArray, replicaId)
			}
			offset += int((lenghtOfReplicaArray - 1) * 4)
		}

		// For simplicity, skipping arrays parsing
		partitionRecord := PartitionRecord{
			FrameVersion: frameVersion,
			Type:         valueType,
			Version:      version,
			ParitionId:   paritionId,
			TopicId:      topicUuid,
			ReplicaArray: replicaArray,
		}
		return partitionRecord, nil
	default:
		return nil, fmt.Errorf("unknown value type: %d", valueType)
	}
}

func parseRecord(data []byte, recordLenght int) (Record, error) {
	offset := 0
	attributes := int8(data[offset])
	offset++
	timestampDelta, bytesRead, _ := readSignedVarint(data[offset:])
	offset += bytesRead
	offsetDelta, bytesRead, _ := readSignedVarint(data[offset:])
	offset += bytesRead
	keyLength, keyBytesRead, _ := readSignedVarint(data[offset:])
	offset += keyBytesRead
	var key []byte
	if keyLength > 0 {
		key = data[offset : offset+int(keyLength)]
		offset = offset + int(keyLength)

	}
	valueLength, valueBytesRead, _ := readSignedVarint(data[offset:])
	offset += valueBytesRead
	value, _ := parseRecordValue(data[offset:offset+int(valueLength)], int(valueLength))
	headersBytes := data[offset+int(valueLength) : recordLenght]
	fmt.Printf("parseRecord > HeadersBytes %v\n", headersBytes)
	return Record{
		Attributes:     attributes,
		TimestampDelta: int(timestampDelta),
		OffsetDelta:    int(offsetDelta),
		Key:            key,
		Value:          value,
	}, nil
}

func parseRecordBatch(data []byte) (RecordBatch, error) {
	partitionLeaderEpoch := decodeInt32(data[0:4])
	magicByte := decodeInt8(data[4])
	crc := decodeInt32(data[5:9])
	attributes := decodeInt16(data[9:11])
	lastOffsetDelta := decodeInt32(data[11:15])
	firstTimestamp := decodeInt64(data[15:23])
	maxTimestamp := decodeInt64(data[23:31])
	producerId := decodeInt64(data[31:39])
	producerEpoch := decodeInt16(data[39:41])
	baseSequence := decodeInt32(data[41:45])
	recordsLength := decodeInt32(data[45:49])
	fmt.Printf("parseRecordBatch > Parsed RecordBatch\n")
	fmt.Printf("  PartitionLeaderEpoch: %d\n", partitionLeaderEpoch)
	fmt.Printf("  MagicByte: %d\n", magicByte)
	fmt.Printf("  CRC: %d\n", crc)
	fmt.Printf("  Attributes: %d\n", attributes)
	fmt.Printf("  LastOffsetDelta: %d\n", lastOffsetDelta)
	fmt.Printf("  FirstTimestamp: %d\n", firstTimestamp)
	fmt.Printf("  MaxTimestamp: %d\n", maxTimestamp)
	fmt.Printf("  ProducerId: %d\n", producerId)
	fmt.Printf("  ProducerEpoch: %d\n", producerEpoch)
	fmt.Printf("  BaseSequence: %d\n", baseSequence)
	fmt.Printf("  RecordsLength: %d\n", recordsLength)
	var records []Record
	offset := 49
	for range recordsLength {
		recordLength, recordLengthBytesRead, _ := readSignedVarint(data[offset:])
		offset += recordLengthBytesRead
		record, _ := parseRecord(data[offset:offset+int(recordLength)], int(recordLength))
		fmt.Printf("parseRecordBatch > Parsed Record %v\n", record)
		records = append(records, record)
		offset += int(recordLength)
	}
	fmt.Printf("parseRecordBatch > Finished parsing RecordBatch\n")

	return RecordBatch{
		PartitionLeaderEpoch: partitionLeaderEpoch,
		MagicByte:            magicByte,
		CRC:                  crc,
		Attributes:           int16(attributes),
		LastOffsetDelta:      lastOffsetDelta,
		FirstTimestamp:       firstTimestamp,
		MaxTimestamp:         maxTimestamp,
		ProducerId:           producerId,
		ProducerEpoch:        producerEpoch,
		BaseSequence:         baseSequence,
		Records:              records,
	}, nil
}

func parseClusterMetadataLog(data []byte) ([]RecordBatch, error) {
	var recordBatches []RecordBatch
	offset := 0

	for offset < len(data) {
		baseOffset := decodeInt64(data[offset : offset+8])
		offset += 8

		batchLength := decodeInt32(data[offset : offset+4])
		offset += 4
		fmt.Printf("parseClusterMetadataLog > Parsing RecordBatch with baseOffset %d and length %d\n", baseOffset, batchLength)

		recordBatch, _ := parseRecordBatch(data[offset : offset+int(batchLength)])
		recordBatch.RawBytes = data[offset-12 : offset+int(batchLength)] // include baseOffset and batchLength bytes
		recordBatches = append(recordBatches, recordBatch)
		offset += int(batchLength)
	}
	return recordBatches, nil
}
