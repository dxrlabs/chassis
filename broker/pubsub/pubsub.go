// Package pubsub is a GCP Pub/Sub-backed broker.Bus implementation.
// Subject maps to a topic ID within projectID. Subscribe creates (or reuses)
// a subscription named "{group}-{subject}".
package pubsub

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"sync"
	"time"

	gcppubsub "cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/dxrlabs/chassis/broker"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	drainTimeout            = 10 * time.Second
	defaultAckDeadline      = 20 * time.Second
	minAckDeadlineSeconds   = 10
	maxAckDeadlineSeconds   = 600
	defaultSubscribeTimeout = 15 * time.Second
)

// Option customizes the Pub/Sub client.
type Option func(*options)

type options struct {
	group            string
	ackDeadline      time.Duration
	subscribeTimeout time.Duration
	autoCreateTopic  bool
}

// WithGroup sets the subscription name prefix (default "chassis").
func WithGroup(group string) Option {
	return func(o *options) { o.group = group }
}

// WithAckDeadline sets the subscription ack deadline (clamped to 10s..600s, default 20s).
func WithAckDeadline(d time.Duration) Option {
	return func(o *options) { o.ackDeadline = d }
}

// WithSubscribeTimeout sets the timeout for creating/verifying subscriptions (default 15s).
func WithSubscribeTimeout(d time.Duration) Option {
	return func(o *options) { o.subscribeTimeout = d }
}

// WithAutoCreateTopic automatically ensures topics exist before publishing or subscribing.
// Useful for local development and the Pub/Sub emulator; defaults to false for strict prod.
func WithAutoCreateTopic(enable bool) Option {
	return func(o *options) { o.autoCreateTopic = enable }
}

type publisherKey struct {
	subject string
	ordered bool
}

// Client is a GCP Pub/Sub-backed Publisher and Subscriber.
type Client struct {
	client           *gcppubsub.Client
	log              *slog.Logger
	group            string
	project          string
	ackDeadlineSec   int32
	subscribeTimeout time.Duration
	autoCreateTopic  bool

	mu            sync.Mutex
	publishers    map[publisherKey]*gcppubsub.Publisher
	ensuredTopics map[string]bool
	cancels       []context.CancelFunc
	wg            sync.WaitGroup
}

var _ broker.Bus = (*Client)(nil)

// New creates a Pub/Sub client for projectID.
// Credentials follow Application Default Credentials (or PUBSUB_EMULATOR_HOST).
func New(ctx context.Context, projectID string, log *slog.Logger, opts ...Option) (*Client, func(), error) {
	if projectID == "" {
		return nil, nil, fmt.Errorf("pubsub: projectID is required")
	}
	if log == nil {
		log = slog.Default()
	}
	log = log.With("component", "broker/pubsub")

	cfg := options{
		group:            "chassis",
		ackDeadline:      defaultAckDeadline,
		subscribeTimeout: defaultSubscribeTimeout,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.subscribeTimeout <= 0 {
		cfg.subscribeTimeout = defaultSubscribeTimeout
	}

	ackSec := clampAckDeadlineSeconds(cfg.ackDeadline)

	client, err := gcppubsub.NewClient(ctx, projectID)
	if err != nil {
		return nil, nil, fmt.Errorf("pubsub: client: %w", err)
	}

	c := &Client{
		client:           client,
		log:              log,
		group:            cfg.group,
		project:          projectID,
		ackDeadlineSec:   ackSec,
		subscribeTimeout: cfg.subscribeTimeout,
		autoCreateTopic:  cfg.autoCreateTopic,
		publishers:       make(map[publisherKey]*gcppubsub.Publisher),
		ensuredTopics:    make(map[string]bool),
	}
	cleanup := func() { c.drainAndClose() }
	log.Info("ready", "project", projectID, "group", cfg.group)
	return c, cleanup, nil
}

func clampAckDeadlineSeconds(d time.Duration) int32 {
	sec := int(d / time.Second)
	if sec < minAckDeadlineSeconds {
		return minAckDeadlineSeconds
	}
	if sec > maxAckDeadlineSeconds {
		return maxAckDeadlineSeconds
	}
	return int32(sec)
}

// EnsureTopic verifies topicID exists in projectID, creating it if missing.
func (c *Client) EnsureTopic(ctx context.Context, topicID string) error {
	if topicID == "" {
		return fmt.Errorf("pubsub: topicID is required")
	}

	c.mu.Lock()
	already := c.ensuredTopics[topicID]
	c.mu.Unlock()
	if already {
		return nil
	}

	topicName := fmt.Sprintf("projects/%s/topics/%s", c.project, topicID)
	_, err := c.client.TopicAdminClient.GetTopic(ctx, &pubsubpb.GetTopicRequest{
		Topic: topicName,
	})
	if err != nil {
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("pubsub: get topic %s: %w", topicID, err)
		}
		_, err = c.client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{
			Name: topicName,
		})
		if err != nil && status.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("pubsub: create topic %s: %w", topicID, err)
		}
		c.log.Info("created topic", "topic", topicID)
	}

	c.mu.Lock()
	c.ensuredTopics[topicID] = true
	c.mu.Unlock()
	return nil
}

// Publish publishes a message with optional attributes and ordering key.
func (c *Client) Publish(ctx context.Context, msg broker.Message) error {
	if msg.Subject == "" {
		return fmt.Errorf("pubsub: subject is required")
	}
	if c.autoCreateTopic {
		if err := c.EnsureTopic(ctx, msg.Subject); err != nil {
			return err
		}
	}

	ordered := msg.OrderingKey != ""
	pub := c.publisher(msg.Subject, ordered)

	pbMsg := &gcppubsub.Message{
		Data:        msg.Payload,
		OrderingKey: msg.OrderingKey,
	}
	if len(msg.Attributes) > 0 {
		pbMsg.Attributes = maps.Clone(msg.Attributes)
	}

	result := pub.Publish(ctx, pbMsg)
	if _, err := result.Get(ctx); err != nil {
		if ordered {
			pub.ResumePublish(msg.OrderingKey)
		}
		return fmt.Errorf("pubsub: publish %s: %w", msg.Subject, err)
	}
	return nil
}

func (c *Client) publisher(subject string, ordered bool) *gcppubsub.Publisher {
	key := publisherKey{subject: subject, ordered: ordered}
	c.mu.Lock()
	defer c.mu.Unlock()
	if p, ok := c.publishers[key]; ok {
		return p
	}
	p := c.client.Publisher(subject)
	if ordered {
		p.EnableMessageOrdering = true
	}
	c.publishers[key] = p
	return p
}

// Subscribe receives messages from topic = subject via a durable subscription.
func (c *Client) Subscribe(subject string, handler broker.Handler) error {
	if subject == "" {
		return fmt.Errorf("pubsub: subject is required")
	}
	if handler == nil {
		return fmt.Errorf("pubsub: handler is required")
	}

	adminCtx, adminCancel := context.WithTimeout(context.Background(), c.subscribeTimeout)
	defer adminCancel()

	if c.autoCreateTopic {
		if err := c.EnsureTopic(adminCtx, subject); err != nil {
			return err
		}
	}

	subID := c.group + "-" + subject
	subName := fmt.Sprintf("projects/%s/subscriptions/%s", c.project, subID)
	topicName := fmt.Sprintf("projects/%s/topics/%s", c.project, subject)

	if err := c.ensureSubscription(adminCtx, subName, topicName); err != nil {
		return err
	}

	sub := c.client.Subscriber(subName)

	subCtx, cancel := context.WithCancel(context.Background())
	c.mu.Lock()
	c.cancels = append(c.cancels, cancel)
	c.mu.Unlock()

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		err := sub.Receive(subCtx, func(ctx context.Context, msg *gcppubsub.Message) {
			if err := handler(ctx, subject, msg.Data); err != nil {
				c.log.Error("handler failed", "subject", subject, "err", err)
				msg.Nack()
				return
			}
			msg.Ack()
		})
		if err != nil && subCtx.Err() == nil {
			c.log.Error("receive stopped", "subject", subject, "err", err)
		}
	}()

	c.log.Info("subscribed", "subject", subject, "subscription", subID)
	return nil
}

func (c *Client) ensureSubscription(ctx context.Context, subName, topicName string) error {
	_, err := c.client.SubscriptionAdminClient.GetSubscription(ctx, &pubsubpb.GetSubscriptionRequest{
		Subscription: subName,
	})
	if err == nil {
		return nil
	}
	if status.Code(err) != codes.NotFound {
		return fmt.Errorf("pubsub: get subscription: %w", err)
	}
	_, err = c.client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:               subName,
		Topic:              topicName,
		AckDeadlineSeconds: c.ackDeadlineSec,
	})
	if err != nil {
		if status.Code(err) == codes.AlreadyExists {
			return nil
		}
		return fmt.Errorf("pubsub: create subscription: %w", err)
	}
	return nil
}

func (c *Client) drainAndClose() {
	c.mu.Lock()
	cancels := append([]context.CancelFunc(nil), c.cancels...)
	pubs := make([]*gcppubsub.Publisher, 0, len(c.publishers))
	for _, p := range c.publishers {
		pubs = append(pubs, p)
	}
	c.mu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}

	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(drainTimeout):
		c.log.Warn("handler drain timed out", "timeout", drainTimeout)
	}

	for _, p := range pubs {
		p.Stop()
	}
	_ = c.client.Close()
	c.log.Info("closed")
}
