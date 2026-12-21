package kafka

import "github.com/twmb/franz-go/pkg/kgo"

type Headers struct {
	Record *kgo.Record
}

func (h Headers) Get(key string) string {
	for i := len(h.Record.Headers) - 1; i >= 0; i-- {
		if h.Record.Headers[i].Key == key {
			return string(h.Record.Headers[i].Value)
		}
	}
	return ""
}

func (h Headers) Set(key, value string) {
	headers := h.Record.Headers[:0]
	for _, header := range h.Record.Headers {
		if header.Key != key {
			headers = append(headers, header)
		}
	}
	headers = append(headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	h.Record.Headers = headers
}

func (h Headers) Keys() []string {
	keys := make([]string, 0, len(h.Record.Headers))
	for _, header := range h.Record.Headers {
		keys = append(keys, header.Key)
	}
	return keys
}
