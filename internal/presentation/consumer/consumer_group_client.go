package consumer

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type franzGroupClient struct {
	client *kgo.Client
	topic  string
	group  string
}

func (c *franzGroupClient) poll(ctx context.Context) []Record {
	pollContext, cancel := context.WithTimeout(ctx, idlePollWait)
	defer cancel()
	return collectRecords(c.client.PollRecords(pollContext, maximumPollRecords))
}

func (c *franzGroupClient) commitOffsets(ctx context.Context, offsets map[int32]int64) error {
	var commitError error
	c.client.CommitOffsetsSync(ctx, c.buildOffsets(offsets), func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, _ *kmsg.OffsetCommitResponse, err error) {
		commitError = err
	})
	return commitError
}

func (c *franzGroupClient) pause(partitions []int32) {
	c.client.PauseFetchPartitions(map[string][]int32{c.topic: partitions})
}

func (c *franzGroupClient) rewindOffsets(offsets map[int32]int64) {
	c.client.SetOffsets(c.buildOffsets(offsets))
}

func (c *franzGroupClient) resumePartitions(partitions []int32) {
	c.client.ResumeFetchPartitions(map[string][]int32{c.topic: partitions})
}

func (c *franzGroupClient) allowRebalance() {
	c.client.AllowRebalance()
}

func (c *franzGroupClient) measureLag(ctx context.Context) (map[int32]int64, error) {
	described, err := kadm.NewClient(c.client).Lag(ctx, c.group)
	group := described[c.group]
	lags := map[int32]int64{}
	for partition, lag := range group.Lag[c.topic] {
		lags[partition] = lag.Lag
	}
	return lags, errors.Join(err, group.Error())
}

func (c *franzGroupClient) buildOffsets(offsets map[int32]int64) map[string]map[int32]kgo.EpochOffset {
	partitions := make(map[int32]kgo.EpochOffset, len(offsets))
	for partition, offset := range offsets {
		partitions[partition] = kgo.EpochOffset{Epoch: unknownEpoch, Offset: offset}
	}
	return map[string]map[int32]kgo.EpochOffset{c.topic: partitions}
}
