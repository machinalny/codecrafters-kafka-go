package main

import (
	"bytes"
	"fmt"
)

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
	message_size_int_32    []byte
	correlation_id_int_32  []byte
	error_code_int_16      []byte
	api_versions_array     []byte
	throttle_time_ms_int32 []byte
}

type ApiKey struct {
	key         int16
	min_version int16
	max_version int16
}

type KafkaResponseDecoded struct {
	message_size     int32
	correlation_id   int32
	error_code       int16
	api_key_array    []ApiKey
	throttle_time_ms int32
}

type KafkaMessage struct {
	message_size         []byte
	message_size_decoded int32
	header               KafkaHeader
	body                 string
}

func (k KafkaResponse) produce() []byte {
	var response []byte
	response = append(response, k.correlation_id_int_32...)
	response = append(response, k.error_code_int_16...)
	response = append(response, k.api_versions_array...)
	response = append(response, k.throttle_time_ms_int32...)
	response = append(response, 0x00) // TAG_BUFFER
	response = append(encodeInt32(int32(len(response))), response...)
	return response
}

func (k KafkaResponse) decode() KafkaResponseDecoded {
	// Decode array.
	// First byte is size
	var apiKeys []ApiKey
	array_reader := bytes.NewReader(k.api_versions_array)
	array_size := make([]byte, 1)
	_, err := array_reader.Read(array_size)
	if err != nil {
		fmt.Println("error")
	}
	array_size_decoded, _, _ := readKafkaVarint(array_size)
	for range array_size_decoded {
		apiData := make([]byte, 7)
		apiKeys = append(apiKeys, ApiKey{
			decodeInt16(apiData[:2]),
			decodeInt16(apiData[2:4]),
			decodeInt16(apiData[4:6]),
		})
	}

	return KafkaResponseDecoded{
		decodeInt32(k.message_size_int_32),
		decodeInt32(k.correlation_id_int_32),
		decodeInt16(k.error_code_int_16),
		apiKeys,
		decodeInt32(k.throttle_time_ms_int32),
	}

}

func (a ApiKey) encode() []byte {
	var response []byte
	response = append(response, encodeInt16(a.key)...)
	response = append(response, encodeInt16(a.min_version)...)
	response = append(response, encodeInt16(a.max_version)...)
	response = append(response, 0x00) // TAG_BUFFER
	return response
}

func (k KafkaResponseDecoded) encode() KafkaResponse {
	var apiVersionsArray []byte
	apiVersionsArray = append(apiVersionsArray, writeKafkaVarint(len(k.api_key_array) + 1)...)
	fmt.Printf("Array length! %d\n", len(k.api_key_array))
	fmt.Printf("Encoded value %+v\n", apiVersionsArray)
	for _, apiKey := range k.api_key_array {
		apiVersionsArray = append(apiVersionsArray, apiKey.encode()...)
	}
	return KafkaResponse{
		encodeInt32(k.message_size),
		encodeInt32(k.correlation_id),
		encodeInt16(k.error_code),
		apiVersionsArray,
		encodeInt32(k.throttle_time_ms),
	}
}
