package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"regexp"
	"sync"
	"sync/atomic"
	"time"

	"github.com/local/distributed-webhook-platform/internal/domain"
	amqp "github.com/rabbitmq/amqp091-go"
)

type Topology struct{ Exchange, Queue, RoutingKey string }

func (t Topology) Declare(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(t.Exchange, "direct", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(t.Queue, true, false, false, false, amqp.Table{"x-queue-type": "classic"}); err != nil {
		return err
	}
	if err := ch.QueueBind(t.Queue, t.RoutingKey, t.Exchange, false, nil); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(t.DeadQueue(), true, false, false, false, amqp.Table{"x-queue-type": "classic"}); err != nil {
		return err
	}
	return ch.QueueBind(t.DeadQueue(), t.DeadRoutingKey(), t.Exchange, false, nil)
}
func (t Topology) DeadQueue() string      { return t.Queue + ".dead" }
func (t Topology) DeadRoutingKey() string { return t.RoutingKey + ".dead" }

type wire struct {
	DeliveryID string `json:"delivery_id"`
}

var uuid = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

type boundedConn struct {
	net.Conn
	timeout time.Duration
}

func (c boundedConn) Write(b []byte) (int, error) {
	if err := c.Conn.SetWriteDeadline(time.Now().Add(c.timeout)); err != nil {
		return 0, err
	}
	return c.Conn.Write(b)
}
func Dial(ctx context.Context, url string, timeout time.Duration) (*amqp.Connection, error) {
	var socket net.Conn
	c, err := amqp.DialConfig(url, amqp.Config{Heartbeat: 10 * time.Second, Dial: func(network, addr string) (net.Conn, error) {
		raw, err := (&net.Dialer{Timeout: timeout}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		socket = raw
		if err = raw.SetDeadline(time.Now().Add(timeout)); err != nil {
			raw.Close()
			return nil, err
		}
		return boundedConn{raw, timeout}, nil
	}})
	if err != nil {
		if socket != nil {
			socket.Close()
		}
		return nil, errors.New("AMQP connection unavailable")
	}
	if socket != nil {
		if err = socket.SetDeadline(time.Time{}); err != nil {
			c.CloseDeadline(time.Now().Add(time.Second))
			return nil, err
		}
	}
	return c, nil
}

// Publisher is session-scoped and serialized: one in-flight message makes returns unambiguous.
type Publisher struct {
	Conn     *amqp.Connection
	Channel  *amqp.Channel
	Topology Topology
	returns  <-chan amqp.Return
	mu       sync.Mutex
}

func NewPublisher(ctx context.Context, url string, t Topology, timeout time.Duration) (*Publisher, error) {
	conn, err := Dial(ctx, url, timeout)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { conn.CloseDeadline(time.Now().Add(time.Second)) })
	defer stop()
	ch, err := conn.Channel()
	if err == nil {
		err = t.Declare(ch)
	}
	if err == nil {
		err = ch.Confirm(false)
	}
	if err != nil {
		conn.CloseDeadline(time.Now().Add(time.Second))
		return nil, errors.New("AMQP topology or channel unavailable")
	}
	return &Publisher{Conn: conn, Channel: ch, Topology: t, returns: ch.NotifyReturn(make(chan amqp.Return, 1))}, nil
}
func (p *Publisher) Close() { p.Conn.CloseDeadline(time.Now().Add(2 * time.Second)) }
func (p *Publisher) Publish(ctx context.Context, m domain.OutboxMessage) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	body, err := json.Marshal(wire{m.DeliveryID})
	if err != nil {
		return err
	}
	routing := p.Topology.RoutingKey
	kind := "webhook.delivery"
	if m.Kind == "dead_letter" {
		routing = p.Topology.DeadRoutingKey()
		kind = "webhook.delivery.dead_letter"
	} else if m.Kind != "" && m.Kind != "delivery" {
		return errors.New("unknown outbox kind")
	}
	confirm, err := p.Channel.PublishWithDeferredConfirmWithContext(ctx, p.Topology.Exchange, routing, true, false, amqp.Publishing{Type: kind, ContentType: "application/json", DeliveryMode: amqp.Persistent, MessageId: m.ID, CorrelationId: m.DeliveryID, Timestamp: time.Now().UTC(), Body: body})
	if err != nil {
		return errors.New("publish failed")
	}
	if confirm == nil {
		return errors.New("publisher confirms disabled")
	}
	ack, err := confirm.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !ack {
		return errors.New("publication not confirmed")
	}
	// AMQP orders basic.return before basic.ack; NotifyReturn's buffered send is synchronous.
	select {
	case <-p.returns:
		return errors.New("publication unroutable")
	default:
		return nil
	}
}

type Handler interface {
	Process(context.Context, string) error
}
type Consumer struct {
	URL         string
	Topology    Topology
	Concurrency int
	Timeout     time.Duration
	Ready       *atomic.Bool
}

func (c *Consumer) RunSession(ctx context.Context, handler Handler) error {
	conn, err := Dial(ctx, c.URL, c.Timeout)
	if err != nil {
		return err
	}
	defer func() { conn.CloseDeadline(time.Now().Add(2 * time.Second)) }()
	session, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(session, func() { conn.CloseDeadline(time.Now().Add(time.Second)) })
	defer stop()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	if err = c.Topology.Declare(ch); err != nil {
		return err
	}
	if err = ch.Qos(c.Concurrency, 0, false); err != nil {
		return err
	}
	deliveries, err := ch.ConsumeWithContext(session, c.Topology.Queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	connClosed := conn.NotifyClose(make(chan *amqp.Error, 1))
	c.Ready.Store(true)
	defer c.Ready.Store(false)
	failures := make(chan error, c.Concurrency)
	var wg sync.WaitGroup
	for i := 0; i < c.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-session.Done():
					return
				case d, ok := <-deliveries:
					if !ok {
						select {
						case failures <- errors.New("consumer canceled"):
						default:
						}
						return
					}
					var message wire
					if len(d.Body) > 1024 || json.Unmarshal(d.Body, &message) != nil || !uuid.MatchString(message.DeliveryID) {
						if err := d.Reject(false); err != nil {
							select {
							case failures <- err:
							default:
							}
							return
						}
						continue
					}
					if err := handler.Process(session, message.DeliveryID); err != nil {
						select {
						case failures <- err:
						default:
						}
						return
					}
					if session.Err() != nil {
						return
					}
					if err := d.Ack(false); err != nil {
						select {
						case failures <- err:
						default:
						}
						return
					}
				}
			}
		}()
	}
	select {
	case <-ctx.Done():
		err = ctx.Err()
	case err = <-failures:
	case <-closed:
		err = errors.New("consumer channel closed")
	case <-connClosed:
		err = errors.New("consumer connection closed")
	}
	cancel()
	wg.Wait()
	return fmt.Errorf("consumer session ended: %w", err)
}
