package main

type KafkaHeader struct {
	request_api_key_int_16 []byte
	request_api_key_decoded int16
	request_api_version_int_16 []byte
	request_api_version_decoded int16
	correlation_id_int_32  []byte
	correlation_id_decoded int32
	client_id string
	tab_buffer string

}

type KafkaMessage struct {
	message_size         []byte
	message_size_decoded int32
	header               KafkaHeader
	body                 string
}
