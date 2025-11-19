package main

import "github.com/google/uuid"

type KafkaResponseEncoder interface {
	Encode() []byte
	GetCorrelationId() int32
}

type KafkaRequest interface {
	GetHeader() KafkaRequestHeader
}

type BaseRequest struct {
	Header KafkaRequestHeader
}

type KafkaRequestHeader struct {
	ApiKey        int16
	ApiVersion    int16
	CorrelationId int32
	ClientId      string
}

type NoopKafkaRequest struct {
	BaseRequest
}

func (r NoopKafkaRequest) GetHeader() KafkaRequestHeader {
	return r.Header
}

type DescribeTopicPartitionsRequest struct {
	BaseRequest
	Topics     []string
	ResponsePartitionLimit int32
	NextCursor byte
}

func (r DescribeTopicPartitionsRequest) GetHeader() KafkaRequestHeader {
	return r.Header
}

type ApiVersionsRequest struct {
	BaseRequest
	ClientId string
	ClientSoftwareVersion string	
}

func (r ApiVersionsRequest) GetHeader() KafkaRequestHeader {
	return r.Header
}

type KafkaHeader struct {
	request_api_key_int_16      []byte
	request_api_key_decoded     int16
	request_api_version_int_16  []byte
	request_api_version_decoded int16
	correlation_id_int_32       []byte
	correlation_id_decoded      int32
	client_id                   string
	tab_buffer                  string
}

type KafkaMessage struct {
	message_size         []byte
	message_size_decoded int32
	header               KafkaHeader
	body                 string
}

func (b BaseResponse) GetCorrelationId() int32 {
	return b.CorrelationId
}

type BaseResponse struct {
	CorrelationId int32
	ErrorCode     int16
}

type ApiVersionsResponseV4 struct {
	BaseResponse
	ApiKeys        []ApiKey
	ThrottleTimeMs int32
}

func (r ApiVersionsResponseV4) Encode() []byte {
	var response []byte
	response = append(response, encodeInt32(r.CorrelationId)...)
	response = append(response, encodeInt16(r.ErrorCode)...)

	// Compact array encoding (length + 1)
	response = append(response, writeKafkaVarint(len(r.ApiKeys)+1)...)
	for _, apiKey := range r.ApiKeys {
		response = append(response, apiKey.encode()...)
	}
	response = append(response, encodeInt32(r.ThrottleTimeMs)...)
	response = append(response, 0x00) // TAG_BUFFER

	// Prepend message size
	return append(encodeInt32(int32(len(response))), response...)
}

type ApiKey struct {
	key         int16
	min_version int16
	max_version int16
}

type DescribeTopicPartitions struct {
	BaseResponse
	ThrottleTimeMs int32
	Topics         []Topic
	NextCursor     byte
}

func (r DescribeTopicPartitions) Encode() []byte {
	var response []byte
	response = append(response, encodeInt32(r.CorrelationId)...)
	response = append(response, 0x00) // TAG_BUFFER

	response = append(response, encodeInt32(r.ThrottleTimeMs)...)
	// Compact array encoding (length + 1)
	response = append(response, writeKafkaVarint(len(r.Topics)+1)...)
	for _, topic := range r.Topics {
		response = append(response, topic.encode()...)
	}
	response = append(response, r.NextCursor)
	response = append(response, 0x00) // TAG_BUFFER

	// Prepend message size
	return append(encodeInt32(int32(len(response))), response...)
}

type Topic struct {
	ErrorCode                 int16
	TopicName                 string
	TopicID                   uuid.UUID
	IsInternal                bool
	PartitionsArray           int
	TopicAuthorizedOperations int32
}

func (t Topic) encode() []byte {
	var response []byte
	response = append(response, encodeInt16(t.ErrorCode)...)
	response = append(response, writeKafkaString(t.TopicName)...)
	topicBytes := t.TopicID[:]
	response = append(response, topicBytes...)
	if t.IsInternal {
		response = append(response, 0x01)
	} else {
		response = append(response, 0x00)
	}
	response = append(response, writeKafkaVarint(t.PartitionsArray)...)
	response = append(response, encodeInt32(t.TopicAuthorizedOperations)...)
	response = append(response, 0x00) // TAG_BUFFER
	return response
}

func (a ApiKey) encode() []byte {
	var response []byte
	response = append(response, encodeInt16(a.key)...)
	response = append(response, encodeInt16(a.min_version)...)
	response = append(response, encodeInt16(a.max_version)...)
	response = append(response, 0x00) // TAG_BUFFER
	return response
}
