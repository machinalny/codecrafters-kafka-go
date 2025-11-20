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

func parseRecordValue(data []byte, valueLenght int) (Value, error) {
	fmt.Printf("Value bytes %v\n", data)
	frameVersion := int8(data[0])
	valueType := int8(data[1])
	version := int8(data[2])
	fmt.Printf("Parsed Record Value with FrameVersion %d, Type %d, Version %d\n", frameVersion, valueType, version)
	offset := 3
	switch valueType {
	case 12: // FeatureLevelRecord
		nameLength, nameBytesRead, _ := readKafkaVarint(data[offset:])
		offset += nameBytesRead
		nameBytes := data[offset : offset+int(nameLength)-1]
		name := string(nameBytes)
		offset += int(nameLength)
		featureLevelBytes := data[offset : offset+2]
		featureLevel := decodeInt16(featureLevelBytes)
		offset += 2
		taggedBytes := data[offset:]
		taggedFieldsCount, bytesRead, _ := readKafkaVarint(taggedBytes)
		offset += bytesRead
		fmt.Printf("READ %d from %d\n", offset, valueLenght)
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
		fmt.Printf("Name lenght %d\n", int(nameLength) - 1)
		nameBytes := data[offset : offset+int(nameLength)-1]
		name := string(nameBytes)
		fmt.Printf("name bytes %v\n", nameBytes)
		fmt.Printf("name %s\n", name)
		offset += int(nameLength)
		topicUuidBytes := data[offset : offset+16]
		fmt.Printf("topicUuidBytes %v\n", topicUuidBytes)
		topicUuid, _ := uuid.FromBytes(topicUuidBytes)
		fmt.Printf("topicUuid %s\n", topicUuid.String())
		offset += 16
		taggedBytes := data[offset:]
		taggedFieldsCount, bytesRead, _ := readKafkaVarint(taggedBytes)
		fmt.Printf("taggedFieldsCount %d\n", taggedFieldsCount)
		offset += bytesRead
		fmt.Printf("READ %d from %d\n", offset, valueLenght)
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
	timestampDelta, bytesRead, _ := readKafkaVarint(data[offset:])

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
	fmt.Printf("Parsed Record with Attributes %d, TimestampDelta %d, OffsetDelta %d, KeyLength %d\n",
		attributes, timestampDelta, offsetDelta, keyLength)
	fmt.Printf("Current offset %d\n", offset)
	valueLength, valueBytesRead, _ := readKafkaVarint(data[offset:])
	offset += valueBytesRead
	fmt.Printf("Parsed Record with Attributes %d, TimestampDelta %d, OffsetDelta %d, KeyLength %d, ValueLength %d\n",
		attributes, timestampDelta, offsetDelta, keyLength, valueLength)
	value, _ := parseRecordValue(data[offset:offset+int(valueLength)], int(valueLength))
	fmt.Printf("VALUE %v\n", value)
	headersBytes := data[offset+int(valueLength) : recordLenght]
	fmt.Printf("HEADERS BYTES %v\n", headersBytes)
	return Record{
		Attributes:     attributes,
		TimestampDelta: int(timestampDelta),
		OffsetDelta:    int(offsetDelta),
		Key:            key,
		Value:          value,
	}, nil
}

func parseRecordBatch(data []byte, batchLength int) (RecordBatch, error) {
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
	fmt.Printf("RECORDS LENGTH %d\n", recordsLength)
	var records []Record
	offset := 49
	// Print left bytes for debugging
	fmt.Printf("RecordBatch left bytes %v\n", data[offset:batchLength])
	// Print current offset and batch length
	fmt.Printf("Current RecordBatch offset %d, totalBatch %d\n", offset, batchLength)
	// Print difference between batchLength and offset
	fmt.Printf("Remaining bytes in RecordBatch: %d\n", batchLength-offset)
	for range recordsLength {
		fmt.Printf("Current RecordBatch offset %d, totalBatch %d\n", offset, batchLength)
		recordLength, recordLengthBytesRead, _ := readKafkaVarint(data[offset:])
		offset += recordLengthBytesRead
		// Print record length and bytes read for debugging
		fmt.Printf("RecordBatch left bytes %v\n", data[offset:batchLength])
		// Print difference of record length and left bytes for debugging
		fmt.Printf("Remaining bytes in RecordBatch before parsing Record: %d\n", batchLength-offset)
		// Print what is length of record vs remaining bytes
		remainingBytes := batchLength - offset
		fmt.Printf("Record length %d vs Remaining bytes %d\n", recordLength, remainingBytes)
		// Print total for data length
		fmt.Printf("Total bytes in RecordBatch: %d\n", len(data))
		fmt.Printf("Parsed Record with length %d and bytesRead %d\n", recordLength, recordLengthBytesRead)
		record, _ := parseRecord(data[offset:offset+int(recordLength)], int(recordLength))
		fmt.Printf("Parsed Record %v\n", record)
		records = append(records, record)
		offset += int(recordLength)
	}
	fmt.Printf("Parsed total %d Records in RecordBatch\n", len(records))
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
		recordBatch, _ := parseRecordBatch(data[offset:offset+int(batchLength)], int(batchLength))
		recordBatches = append(recordBatches, recordBatch)
		offset += int(batchLength)
		fmt.Printf("Parsed RecordBatch with baseOffset %d and length %d\n", baseOffset, batchLength)
	}
	return recordBatches, nil
}
