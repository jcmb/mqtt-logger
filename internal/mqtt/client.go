package mqtt

import (
	"crypto/tls"
	"fmt"
	"log"
	"sync"
	"time"

	pahomqtt "github.com/eclipse/paho.mqtt.golang"
)

const defaultRetryInterval = 5 * time.Second

// Options configures the MQTT connection.
type Options struct {
	Broker    string
	Port      int
	ClientID  string
	TLS       *tls.Config // nil = cleartext
	OnMessage func(topic string, payload []byte)
	Logger    *log.Logger
	Verbose   bool
	Retry     time.Duration // time between connect attempts; 0 = 5s
}

// Client wraps a Paho MQTT client.
type Client struct {
	opts   Options
	client pahomqtt.Client
	logf   *log.Logger
	topics []string

	mu        sync.Mutex
	connected bool
	everUp    bool
}

// New creates a client (not connected).
func New(opts Options) *Client {
	logf := opts.Logger
	if logf == nil {
		logf = log.Default()
	}
	if opts.Retry <= 0 {
		opts.Retry = defaultRetryInterval
	}
	return &Client{opts: opts, logf: logf}
}

// ConnectAndSubscribe connects to the broker (retrying until success or stop
// is closed), then subscribes. After the first connection, auto-reconnect
// resubscribes via OnConnect. Failures are always logged; Verbose adds attempt detail.
func (c *Client) ConnectAndSubscribe(stop <-chan struct{}, topics []string) error {
	c.topics = append([]string(nil), topics...)

	scheme := "tcp"
	if c.opts.TLS != nil {
		scheme = "ssl"
	}
	addr := fmt.Sprintf("%s://%s:%d", scheme, c.opts.Broker, c.opts.Port)
	c.logf.Printf("mqtt: connecting to %s (will keep retrying until connected)", addr)

	ready := make(chan struct{}, 1)
	c.buildClient(ready)

	attempt := 0
	for {
		attempt++
		if c.opts.Verbose || attempt == 1 {
			c.logf.Printf("mqtt: connect attempt %d to %s:%d", attempt, c.opts.Broker, c.opts.Port)
		}

		token := c.client.Connect()
		ok := token.WaitTimeout(15 * time.Second)
		err := token.Error()

		select {
		case <-stop:
			c.Disconnect()
			return fmt.Errorf("stopped while connecting")
		default:
		}

		if ok && err == nil && c.client.IsConnected() {
			// OnConnect runs subscribe in a goroutine (must not Wait inside the
			// handler — that deadlocks paho). Wait here for first subscribe.
			select {
			case <-ready:
			case <-time.After(30 * time.Second):
				c.logf.Printf("mqtt: connected but subscribe timed out — retrying")
				c.client.Disconnect(100)
				goto sleep
			case <-stop:
				c.Disconnect()
				return fmt.Errorf("stopped while connecting")
			}
			c.logf.Printf("mqtt: connected to %s:%d", c.opts.Broker, c.opts.Port)
			return nil
		}

		if err == nil {
			if !ok {
				err = fmt.Errorf("timed out waiting for CONNACK")
			} else {
				err = fmt.Errorf("not connected")
			}
		}
		c.logf.Printf("mqtt: cannot reach broker %s:%d: %v — retrying in %s",
			c.opts.Broker, c.opts.Port, err, c.opts.Retry)
		if c.client.IsConnected() {
			c.client.Disconnect(100)
		}

	sleep:
		timer := time.NewTimer(c.opts.Retry)
		select {
		case <-stop:
			timer.Stop()
			c.Disconnect()
			return fmt.Errorf("stopped while connecting")
		case <-timer.C:
		}
	}
}

func (c *Client) buildClient(ready chan struct{}) {
	scheme := "tcp"
	if c.opts.TLS != nil {
		scheme = "ssl"
	}
	brokerURL := fmt.Sprintf("%s://%s:%d", scheme, c.opts.Broker, c.opts.Port)
	o := pahomqtt.NewClientOptions()
	o.AddBroker(brokerURL)
	o.SetClientID(c.opts.ClientID)
	o.SetCleanSession(true) // broker will not keep subscriptions; we resubscribe on every connect
	o.SetAutoReconnect(true)
	o.SetConnectRetry(false) // initial retries owned here for clearer logging
	o.SetOrderMatters(false)
	o.SetKeepAlive(30 * time.Second)
	o.SetMaxReconnectInterval(c.opts.Retry)
	if c.opts.TLS != nil {
		o.SetTLSConfig(c.opts.TLS)
	}
	o.SetDefaultPublishHandler(func(_ pahomqtt.Client, msg pahomqtt.Message) {
		if c.opts.OnMessage != nil {
			c.opts.OnMessage(msg.Topic(), msg.Payload())
		}
	})
	o.SetConnectionLostHandler(func(_ pahomqtt.Client, err error) {
		c.mu.Lock()
		c.connected = false
		c.mu.Unlock()
		c.logf.Printf("mqtt: connection lost to %s:%d: %v — reconnecting",
			c.opts.Broker, c.opts.Port, err)
	})
	o.SetOnConnectHandler(func(_ pahomqtt.Client) {
		c.mu.Lock()
		reconnecting := c.everUp
		c.connected = true
		c.everUp = true
		c.mu.Unlock()
		if reconnecting {
			c.logf.Printf("mqtt: reconnected to %s:%d — resubscribing",
				c.opts.Broker, c.opts.Port)
		}
		// Never token.Wait inside OnConnect — it deadlocks the paho client.
		go func() {
			if err := c.subscribe(reconnecting); err != nil {
				c.logf.Printf("mqtt: subscribe failed: %v", err)
				return
			}
			select {
			case ready <- struct{}{}:
			default:
			}
		}()
	})
	o.SetReconnectingHandler(func(_ pahomqtt.Client, _ *pahomqtt.ClientOptions) {
		c.logf.Printf("mqtt: reconnecting to %s:%d ...", c.opts.Broker, c.opts.Port)
	})

	c.client = pahomqtt.NewClient(o)
}

func (c *Client) subscribe(reconnecting bool) error {
	if c.client == nil || !c.client.IsConnected() {
		return fmt.Errorf("mqtt not connected")
	}
	if len(c.topics) == 0 {
		return nil
	}
	filters := make(map[string]byte, len(c.topics))
	for _, t := range c.topics {
		filters[t] = 1
	}
	token := c.client.SubscribeMultiple(filters, nil)
	if ok := token.WaitTimeout(30 * time.Second); !ok {
		return fmt.Errorf("subscribe timeout")
	}
	if err := token.Error(); err != nil {
		return err
	}
	if reconnecting {
		c.logf.Printf("mqtt: resubscribed (%d topics) after reconnect", len(c.topics))
	} else if c.opts.Verbose {
		for _, t := range c.topics {
			c.logf.Printf("mqtt: subscribed %s", t)
		}
	} else {
		c.logf.Printf("mqtt: subscribed (%d topics)", len(c.topics))
	}
	if c.opts.Verbose && reconnecting {
		for _, t := range c.topics {
			c.logf.Printf("mqtt: resubscribed %s", t)
		}
	}
	return nil
}

// Disconnect closes the MQTT session.
func (c *Client) Disconnect() {
	if c.client != nil && c.client.IsConnected() {
		c.client.Disconnect(250)
	}
}
