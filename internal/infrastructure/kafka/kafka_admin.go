package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const brokerDefaultReplication = -1

type ResourceKind int

const (
	TopicResource ResourceKind = iota
	GroupResource
	TransactionalResource
	ClusterResource
)

type TopicSpec struct {
	Name                  string
	Partitions            int32
	Retention             time.Duration
	IsCompacted           bool
	MinimumInsyncReplicas int
}

type ACLGrant struct {
	Principal  string
	Resource   ResourceKind
	Name       string
	IsPrefixed bool
	Operation  kadm.ACLOperation
}

type topicAdmin interface {
	CreateTopic(ctx context.Context, partitions int32, replicationFactor int16, configs map[string]*string, topic string) (kadm.CreateTopicResponse, error)
	UpdatePartitions(ctx context.Context, set int, topics ...string) (kadm.CreatePartitionsResponses, error)
	AlterTopicConfigs(ctx context.Context, configs []kadm.AlterConfig, topics ...string) (kadm.AlterConfigsResponses, error)
	CreateACLs(ctx context.Context, builder *kadm.ACLBuilder) (kadm.CreateACLsResults, error)
}

type requester interface {
	Request(ctx context.Context, request kmsg.Request) (kmsg.Response, error)
}

type Provisioner struct {
	admin     topicAdmin
	requester requester
	topics    []TopicSpec
	grants    []ACLGrant
}

type serviceAccess struct {
	user      string
	produces  []string
	consumes  []string
	groupName string
}

func NewProvisioner(connection *Connection, topics []TopicSpec, grants []ACLGrant) *Provisioner {
	return &Provisioner{admin: kadm.NewClient(connection.client), requester: connection.client, topics: topics, grants: grants}
}

func (p *Provisioner) ProvisionTopics(ctx context.Context) error {
	if err := p.EnsureTopics(ctx, p.topics); err != nil {
		return err
	}
	return p.EnsureACLs(ctx, p.grants)
}

func (p *Provisioner) EnsureTopics(ctx context.Context, topics []TopicSpec) error {
	var created []string
	for _, topic := range topics {
		isCreated, err := p.ensureTopic(ctx, topic)
		if err != nil {
			return err
		}
		if isCreated {
			created = append(created, topic.Name)
		}
	}
	return p.awaitTopics(ctx, created)
}

func (p *Provisioner) ensureTopic(ctx context.Context, topic TopicSpec) (bool, error) {
	isCreated, err := p.createTopic(ctx, topic)
	if err != nil || isCreated {
		return isCreated, err
	}
	return false, p.updateTopic(ctx, topic)
}

func (p *Provisioner) createTopic(ctx context.Context, topic TopicSpec) (bool, error) {
	response, err := p.admin.CreateTopic(ctx, topic.Partitions, brokerDefaultReplication, topic.buildConfigs(), topic.Name)
	err = errors.Join(err, response.Err)
	if errors.Is(err, kerr.TopicAlreadyExists) {
		return false, nil
	}
	return err == nil, wrapError("creating topic "+topic.Name, err)
}

func (p *Provisioner) updateTopic(ctx context.Context, topic TopicSpec) error {
	counts, err := p.readPartitionCounts(ctx, []string{topic.Name})
	if err != nil {
		return err
	}
	if int32(counts[topic.Name]) < topic.Partitions {
		responses, err := p.admin.UpdatePartitions(ctx, int(topic.Partitions), topic.Name)
		if err = errors.Join(err, responses.Error()); err != nil {
			return wrapError("adding partitions to "+topic.Name, err)
		}
	}
	responses, err := p.admin.AlterTopicConfigs(ctx, topic.buildAlterations(), topic.Name)
	return wrapError("configuring topic "+topic.Name, errors.Join(err, findConfigError(responses)))
}

func (p *Provisioner) awaitTopics(ctx context.Context, names []string) error {
	for len(names) > 0 {
		counts, err := p.readPartitionCounts(ctx, names)
		if err != nil || len(counts) == len(names) {
			return err
		}
	}
	return nil
}

func (p *Provisioner) readPartitionCounts(ctx context.Context, names []string) (map[string]int, error) {
	request := kmsg.NewPtrMetadataRequest()
	for _, name := range names {
		topic := kmsg.NewMetadataRequestTopic()
		topic.Topic = kmsg.StringPtr(name)
		request.Topics = append(request.Topics, topic)
	}
	response, err := request.RequestWith(ctx, p.requester)
	if err != nil {
		return nil, wrapError("reading topic metadata", err)
	}
	counts := make(map[string]int, len(response.Topics))
	for _, topic := range response.Topics {
		if topic.ErrorCode == 0 && topic.Topic != nil {
			counts[*topic.Topic] = len(topic.Partitions)
		}
	}
	return counts, nil
}

func (p *Provisioner) EnsureACLs(ctx context.Context, grants []ACLGrant) error {
	for _, grant := range grants {
		results, err := p.admin.CreateACLs(ctx, grant.buildACL())
		if err != nil {
			return wrapError("creating acl for "+grant.Principal, err)
		}
		if err := grant.checkResults(results); err != nil {
			return err
		}
	}
	return nil
}

func (g ACLGrant) checkResults(results kadm.CreateACLsResults) error {
	for _, result := range results {
		if result.Err != nil {
			return fmt.Errorf("creating acl for %s on %s: %w", g.Principal, g.Name, result.Err)
		}
	}
	return nil
}

func (s TopicSpec) buildConfigs() map[string]*string {
	values := map[string]*string{}
	for _, alteration := range s.buildAlterations() {
		values[alteration.Name] = alteration.Value
	}
	return values
}

func (s TopicSpec) buildAlterations() []kadm.AlterConfig {
	policy, retention := "delete", strconv.FormatInt(s.Retention.Milliseconds(), 10)
	if s.IsCompacted {
		policy, retention = "compact", "-1"
	}
	replicas := strconv.Itoa(s.MinimumInsyncReplicas)
	return []kadm.AlterConfig{
		{Op: kadm.SetConfig, Name: "cleanup.policy", Value: &policy},
		{Op: kadm.SetConfig, Name: "retention.ms", Value: &retention},
		{Op: kadm.SetConfig, Name: "min.insync.replicas", Value: &replicas},
	}
}

func (g ACLGrant) buildACL() *kadm.ACLBuilder {
	builder := kadm.NewACLs().Allow(g.Principal).AllowHosts().Operations(g.Operation)
	switch g.Resource {
	case GroupResource:
		builder = builder.Groups(g.Name)
	case TransactionalResource:
		builder = builder.TransactionalIDs(g.Name)
	case ClusterResource:
		builder = builder.Clusters()
	default:
		builder = builder.Topics(g.Name)
	}
	if g.IsPrefixed {
		return builder.ResourcePatternType(kadm.ACLPatternPrefixed)
	}
	return builder.ResourcePatternType(kadm.ACLPatternLiteral)
}

func findConfigError(responses kadm.AlterConfigsResponses) error {
	for _, response := range responses {
		if response.Err != nil {
			return response.Err
		}
	}
	return nil
}

func (topics TopicNames) BuildTopicSpecs(minimumInsyncReplicas int) []TopicSpec {
	day := 24 * time.Hour
	specs := []TopicSpec{
		{Name: topics.Raw, Partitions: 12, Retention: 3 * day},
		{Name: topics.Matched, Partitions: 12, Retention: 3 * day},
		{Name: topics.DeadLetter, Partitions: 3, Retention: 14 * day},
		{Name: topics.Enriched, Partitions: 12, Retention: 7 * day},
		{Name: topics.Watches, Partitions: 3, IsCompacted: true},
		{Name: topics.AlertRules, Partitions: 3, IsCompacted: true},
		{Name: topics.Targets, Partitions: 3, IsCompacted: true},
		{Name: topics.RuleFailures, Partitions: 3, Retention: 7 * day},
		{Name: topics.Spikes, Partitions: 3, Retention: 7 * day},
	}
	for index := range specs {
		specs[index].MinimumInsyncReplicas = minimumInsyncReplicas
	}
	return specs
}

func (topics TopicNames) BuildACLGrants() []ACLGrant {
	accesses := []serviceAccess{
		{user: "radar_ingest", produces: []string{topics.Raw, topics.Targets}, consumes: []string{topics.Targets}},
		{user: "radar_match", produces: []string{topics.Matched, topics.Spikes, topics.Targets}, consumes: []string{topics.Raw, topics.Watches, topics.Targets}, groupName: "radar-match"},
		{user: "radar_enrich", produces: []string{topics.Enriched, topics.DeadLetter, topics.Matched}, consumes: []string{topics.Matched, topics.DeadLetter}, groupName: "radar-enrich"},
		{user: "radar_index", consumes: []string{topics.Enriched}, groupName: "radar-index"},
		{user: "radar_alert", produces: []string{topics.RuleFailures}, consumes: []string{topics.Enriched, topics.AlertRules, topics.Spikes}, groupName: "radar-alert"},
		{user: "radar_api", produces: []string{topics.Watches, topics.AlertRules, topics.Targets}, consumes: []string{topics.Enriched, topics.RuleFailures, topics.Targets}, groupName: "radar-api"},
		{user: "radar_archive", produces: []string{topics.Raw}, consumes: []string{topics.Raw}, groupName: "radar-archive"},
	}
	var grants []ACLGrant
	for _, access := range accesses {
		grants = append(grants, access.buildGrants(topics)...)
	}
	outbox := topics.PrefixName(outboxTransaction)
	return append(grants,
		ACLGrant{Principal: "User:radar_api", Resource: TransactionalResource, Name: outbox, Operation: kadm.OpWrite},
		ACLGrant{Principal: "User:radar_api", Resource: TransactionalResource, Name: outbox, Operation: kadm.OpDescribe},
		ACLGrant{Principal: "User:radar_keda", Resource: TopicResource, Name: topics.Matched, Operation: kadm.OpDescribe},
		ACLGrant{Principal: "User:radar_keda", Resource: GroupResource, Name: topics.PrefixName("radar-enrich"), Operation: kadm.OpDescribe},
	)
}

func (a serviceAccess) buildGrants(topics TopicNames) []ACLGrant {
	principal := "User:" + a.user
	var grants []ACLGrant
	for _, topic := range a.produces {
		grants = append(grants, ACLGrant{Principal: principal, Resource: TopicResource, Name: topic, Operation: kadm.OpWrite})
	}
	for _, topic := range a.consumes {
		grants = append(grants, ACLGrant{Principal: principal, Resource: TopicResource, Name: topic, Operation: kadm.OpRead})
	}
	if len(a.produces) > 0 {
		grants = append(grants, ACLGrant{Principal: principal, Resource: ClusterResource, Name: "kafka-cluster", Operation: kadm.OpIdempotentWrite})
	}
	if a.groupName != "" {
		grants = append(grants, ACLGrant{Principal: principal, Resource: GroupResource, Name: topics.PrefixName(a.groupName), IsPrefixed: true, Operation: kadm.OpRead})
	}
	return grants
}
