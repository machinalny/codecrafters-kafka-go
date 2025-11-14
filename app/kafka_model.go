package main

type KafkaHeader struct {
	correlation_id         []byte
	correlation_id_decoded int32
}

type KafkaMessage struct {
	message_size         []byte
	message_size_decoded int32
	header               KafkaHeader
	body                 string
}
