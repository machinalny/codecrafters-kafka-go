package main

import "github.com/google/uuid"

type Value interface {
	GetFrameVersion() int8
	GetType() int8
	GetVersion() int8
}

type FeatureLevelRecord struct {
	FrameVersion      int8
	Type              int8
	Version           int8
	Name              string
	FeatureLevel      int16
	TaggedFieldsCount int
}

func (r FeatureLevelRecord) GetFrameVersion() int8 {
	return r.FrameVersion
}

func (r FeatureLevelRecord) GetType() int8 {
	return r.Type
}

func (r FeatureLevelRecord) GetVersion() int8 {
	return r.Version
}

type TopicRecord struct {
	FrameVersion        int8
	Type                int8
	Version             int8
	TopicName           string
	TopicId             uuid.UUID
	TopicPartitionCount int32
	TaggedFieldsCount   int
}

func (r TopicRecord) GetFrameVersion() int8 {
	return r.FrameVersion
}

func (r TopicRecord) GetType() int8 {
	return r.Type
}

func (r TopicRecord) GetVersion() int8 {
	return r.Version
}

type PartitionRecord struct {
	FrameVersion         int8
	Type                 int8
	Version              int8
	ParitionId           int32
	TopicId              uuid.UUID
	ReplicaArray         []int32
	InSyncReplicaArray   []int32
	RemovingReplicaArray []int32
	AddingReplicaArray   []int32
	Leader               int32
	LeaderEpoch          int32
	PartitionLeaderEpoch int32
	DirectoriesArray     []uuid.UUID
	TaggedFieldsCount    int
}

func (r PartitionRecord) GetFrameVersion() int8 {
	return r.FrameVersion
}

func (r PartitionRecord) GetType() int8 {
	return r.Type
}

func (r PartitionRecord) GetVersion() int8 {
	return r.Version
}

type Record struct {
	Attributes     int8
	TimestampDelta int
	OffsetDelta    int
	Key            []byte
	Value          Value
	Headers        []byte
}
type RecordBatch struct {
	PartitionLeaderEpoch int32
	MagicByte            int8
	CRC                  int32
	Attributes           int16
	LastOffsetDelta      int32
	FirstTimestamp       int64
	MaxTimestamp         int64
	ProducerId           int64
	ProducerEpoch        int16
	BaseSequence         int32
	Records              []Record
	RawBytes             []byte
	RawLength            int32
}

type TopicsMap map[string]Topic
type TopicsIdMap map[uuid.UUID]Topic
type TopicRecordsMap map[uuid.UUID][]RecordBatch
