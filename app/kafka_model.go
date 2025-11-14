package main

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

type KafkaResponse struct {
	message_size           []byte
	message_size_decoded   int32
	correlation_id_int_32  []byte
	correlation_id_decoded int32
	error_code_int_16      []byte
	error_code_decoded     int16
}

type KafkaMessage struct {
	message_size         []byte
	message_size_decoded int32
	header               KafkaHeader
	body                 string
}

func (k KafkaResponse) produce() []byte {
	var response []byte
	response = append(response, k.message_size...)
	response = append(response, k.correlation_id_int_32...)
	response = append(response, k.error_code_int_16...)
	return response
}
