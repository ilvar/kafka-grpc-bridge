package bridge

import (
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	bridgev1 "github.com/ilvar/kafka-grpc-bridge/gen/proto/bridge/v1"
)

type TopicMapper struct {
	mapping map[string]string // source → dest
}

func NewTopicMapper(mapping map[string]string) *TopicMapper {
	if mapping == nil {
		mapping = make(map[string]string)
	}
	return &TopicMapper{mapping: mapping}
}

func (m *TopicMapper) Map(topic string) string {
	if dest, ok := m.mapping[topic]; ok {
		return dest
	}
	return topic
}

func RecordToProto(r *kgo.Record) *bridgev1.KafkaRecord {
	headers := make([]*bridgev1.KafkaHeader, len(r.Headers))
	for i, h := range r.Headers {
		headers[i] = &bridgev1.KafkaHeader{
			Key:   h.Key,
			Value: h.Value,
		}
	}
	return &bridgev1.KafkaRecord{
		Topic:       r.Topic,
		Key:         r.Key,
		Value:       r.Value,
		Headers:     headers,
		Partition:   r.Partition,
		Offset:      r.Offset,
		TimestampMs: r.Timestamp.UnixMilli(),
	}
}

func ProtoToRecord(pb *bridgev1.KafkaRecord) *kgo.Record {
	headers := make([]kgo.RecordHeader, len(pb.Headers))
	for i, h := range pb.Headers {
		headers[i] = kgo.RecordHeader{
			Key:   h.Key,
			Value: h.Value,
		}
	}
	return &kgo.Record{
		Topic:     pb.Topic,
		Key:       pb.Key,
		Value:     pb.Value,
		Headers:   headers,
		Timestamp: time.UnixMilli(pb.TimestampMs),
	}
}

func BatchToEnvelope(records []*kgo.Record, mapper *TopicMapper, seq uint64) *bridgev1.KafkaEnvelope {
	pbRecords := make([]*bridgev1.KafkaRecord, len(records))
	for i, r := range records {
		pb := RecordToProto(r)
		pb.Topic = mapper.Map(pb.Topic)
		pbRecords[i] = pb
	}
	return &bridgev1.KafkaEnvelope{Seq: seq, Records: pbRecords}
}

func EnvelopeToRecords(env *bridgev1.KafkaEnvelope) []*kgo.Record {
	records := make([]*kgo.Record, len(env.Records))
	for i, pb := range env.Records {
		records[i] = ProtoToRecord(pb)
	}
	return records
}
