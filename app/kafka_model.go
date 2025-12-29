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

type ProduceRequest struct {
	BaseRequest
	TransactionalId string
	Acks 		  int16
	TimeoutMs       int32
	Topics          []ProduceTopic
}

type ProduceTopic struct {
	TopicName   string
	Partitions []ProducePartition
}

type ProducePartition struct {
	PartitionIndex int32
	Records        []byte
}


func (f ProduceRequest) GetHeader() KafkaRequestHeader {
	return f.Header
}

type FetchRequest struct {
	BaseRequest
	MaxWaitMs           int32
	MinBytes            int32
	MaxBytes            int32
	IsolationLevel      int8
	SessionId           int32
	SessionEpoch        int32
	Topics              []FetchTopic
	ForgottenTopicsData []FetchTopicData
	RackId              string
}

type FetchTopicData struct {
	topicId    uuid.UUID
	partitions int32
}

type FetchPartitionRequest struct {
	Partition          int32
	CurrentLeaderEpoch int32
	FetchOffset        int64
	LastFetchedEpoch   int32
	LogStartOffset     int64
	PartitionMaxBytes  int32
}

type FetchTopic struct {
	TopicId    uuid.UUID
	Partitions []FetchPartitionRequest
}

type DescribeTopicPartitionsRequest struct {
	BaseRequest
	Topics                 []string
	ResponsePartitionLimit int32
	NextCursor             byte
}

func (f FetchRequest) GetHeader() KafkaRequestHeader {
	return f.Header
}

func (r DescribeTopicPartitionsRequest) GetHeader() KafkaRequestHeader {
	return r.Header
}

type ApiVersionsRequest struct {
	BaseRequest
	ClientId              string
	ClientSoftwareVersion string
}

func (r ApiVersionsRequest) GetHeader() KafkaRequestHeader {
	return r.Header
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

type FetchPartition struct {
	PartitionIndex       int32
	ErrorCode            int16
	HighWatermark        int64
	LastStableOffset     int64
	LogStartOffset       int64
	AbortedTransactions  []int64
	PrefferedReadReplica int32
	RecordsBatchLength   int32
	Records              []byte
}

func (p FetchPartition) encode() []byte {
	var response []byte
	response = append(response, encodeInt32(p.PartitionIndex)...)
	response = append(response, encodeInt16(p.ErrorCode)...)
	response = append(response, encodeInt64(p.HighWatermark)...)
	response = append(response, encodeInt64(p.LastStableOffset)...)
	response = append(response, encodeInt64(p.LogStartOffset)...)
	if len(p.AbortedTransactions) == 0 {
		response = append(response, writeKafkaVarint(0)...)
	} else {
		response = append(response, writeKafkaVarint(len(p.AbortedTransactions)+1)...)
		for _, tx := range p.AbortedTransactions {
			response = append(response, encodeInt64(tx)...)
		}
	}
	response = append(response, encodeInt32(p.PrefferedReadReplica)...)
	response = append(response, writeKafkaVarint(len(p.Records)+1)...)
		// Record batch bytes
	response = append(response, p.Records...)
	response = append(response, 0x00) // TAG_BUFFER

	return response
}

type FetchResponse struct {
	TopicID    uuid.UUID
	Partitions []FetchPartition
}

func (r FetchResponse) encode() []byte {
	var response []byte
	topicBytes := r.TopicID[:]
	response = append(response, topicBytes...)
	// Compact array encoding (length + 1)
	response = append(response, writeKafkaVarint(len(r.Partitions)+1)...)
	for _, partition := range r.Partitions {
		response = append(response, partition.encode()...)
	}
	// response = append(response, 0x00) // TAG_BUFFER

	response = append(response, 0x00) // TAG_BUFFER
	return response
}

type Fetch struct {
	BaseResponse
	ThrottleTimeMs int32
	SessionId      int32
	Responses      []FetchResponse
}

func (r Fetch) Encode() []byte {
	var response []byte
	response = append(response, encodeInt32(r.CorrelationId)...)
	// append TAG_BUFFER leftover after headers (assuming it's a single byte for simplicity)
	response = append(response, 0x00) // TAG_BUFFER

	response = append(response, encodeInt32(r.ThrottleTimeMs)...)
	response = append(response, encodeInt16(r.ErrorCode)...)
	response = append(response, encodeInt32(r.SessionId)...)
	// Compact array encoding (length + 1)
	response = append(response, writeKafkaVarint(len(r.Responses)+1)...)
	for _, fetchResponse := range r.Responses {
		response = append(response, fetchResponse.encode()...)
	}
	response = append(response, 0x00) // TAG_BUFFER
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

type Partition struct {
	ErrorCode              int16
	ParitionIndex          int32
	LeaderId               int32
	LeaderEpoch            int32
	ReplicaNodes           []int32
	ISRNodes               []int32
	EligibleLeaderReplicas []int32
	LastKnownELR           []int32
	OfflineReplicas        []int32
}

func (p Partition) encode() []byte {
	var response []byte
	response = append(response, encodeInt16(p.ErrorCode)...)
	response = append(response, encodeInt32(p.ParitionIndex)...)
	response = append(response, encodeInt32(p.LeaderId)...)
	response = append(response, encodeInt32(p.LeaderEpoch)...)
	response = append(response, writeKafkaVarint(len(p.ReplicaNodes)+1)...)
	for _, node := range p.ReplicaNodes {
		response = append(response, encodeInt32(node)...)
	}
	response = append(response, writeKafkaVarint(len(p.ISRNodes)+1)...)
	for _, node := range p.ISRNodes {
		response = append(response, encodeInt32(node)...)
	}
	response = append(response, writeKafkaVarint(len(p.EligibleLeaderReplicas)+1)...)
	for _, node := range p.EligibleLeaderReplicas {
		response = append(response, encodeInt32(node)...)
	}
	response = append(response, writeKafkaVarint(len(p.LastKnownELR)+1)...)
	for _, node := range p.LastKnownELR {
		response = append(response, encodeInt32(node)...)
	}
	response = append(response, writeKafkaVarint(len(p.OfflineReplicas)+1)...)
	for _, node := range p.OfflineReplicas {
		response = append(response, encodeInt32(node)...)
	}
	response = append(response, 0x00) // TAG_BUFFER
	return response
}

type Topic struct {
	ErrorCode                 int16
	TopicName                 string
	TopicID                   uuid.UUID
	IsInternal                bool
	PartitionsArray           []Partition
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
	response = append(response, writeKafkaVarint(len(t.PartitionsArray)+1)...)
	for _, partition := range t.PartitionsArray {
		response = append(response, partition.encode()...)
	}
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


type ProduceResponse struct {
	BaseResponse
	Responses      []ProduceTopicResponse
	ThrottleTimeMs int32
}

type ProduceTopicResponse struct {
	TopicName   string
	Partitions []ProducePartitionResponse
}

type ProducePartitionResponse struct {
	PartitionIndex int32
	ErrorCode      int16
	BaseOffset     int64
	LogAppendTime  int64
	LogStartOffset int64
	RecordsErrorArray []byte
	RecordError    string
}

func (t ProduceTopicResponse) encode() []byte {
	var response []byte
	response = append(response, writeKafkaString(t.TopicName)...)
	// Compact array encoding (length + 1)
	response = append(response, writeKafkaVarint(len(t.Partitions)+1)...)
	for _, partition := range t.Partitions {
		response = append(response, partition.encode()...)
	}
	// response = append(response, 0x00) // TAG_BUFFER

	return response
}

func (p ProducePartitionResponse) encode() []byte {
	var response []byte
	response = append(response, encodeInt32(p.PartitionIndex)...)
	response = append(response, encodeInt16(p.ErrorCode)...)
	response = append(response, encodeInt64(p.BaseOffset)...)
	response = append(response, encodeInt64(p.LogAppendTime)...)
	response = append(response, encodeInt64(p.LogStartOffset)...)
	// Records error array bytes
	response = append(response, writeKafkaVarint(len(p.RecordsErrorArray)+1)...)
	response = append(response, p.RecordsErrorArray...)
	// Compact string encoding (length + 1)
	response = append(response, writeKafkaVarint(len(p.RecordError)+1)...)
	response = append(response, []byte(p.RecordError)...)
	response = append(response, 0x00) // TAG_BUFFER
	return response
}

func (r ProduceResponse) Encode() []byte {
	var response []byte
	response = append(response, encodeInt32(r.CorrelationId)...)
	response = append(response, 0x00) // TAG_BUFFER
	
	// Compact array encoding (length + 1)
	response = append(response, writeKafkaVarint(len(r.Responses)+1)...)
	for _, produceResponse := range r.Responses {
		response = append(response, produceResponse.encode()...)
	}
	response = append(response, encodeInt32(r.ThrottleTimeMs)...)
	response = append(response, 0x00) // TAG_BUFFER

	// Prepend message size
	return append(encodeInt32(int32(len(response))), response...)
}