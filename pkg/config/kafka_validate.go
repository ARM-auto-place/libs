package config

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/rs/zerolog"
)

func (c ConsumerKafkaConfig) Validate() error {
	if strings.TrimSpace(c.Addr) == "" {
		return fmt.Errorf("kafka consumer: address is empty")
	}
	for _, addr := range strings.Split(c.Addr, ",") {
		if strings.TrimSpace(addr) == "" {
			return fmt.Errorf("kafka consumer: address contains an empty broker")
		}
	}
	if strings.TrimSpace(c.Topic) == "" {
		return fmt.Errorf("kafka consumer: topic is empty")
	}
	if strings.TrimSpace(c.Group) == "" {
		return fmt.Errorf("kafka consumer: group is empty")
	}

	switch c.AutoOffsetReset {
	case "", "earliest", "latest":
	default:
		return fmt.Errorf("kafka consumer: unsupported auto offset reset %q", c.AutoOffsetReset)
	}

	sp := c.SecurityProtocol
	if sp == "" {
		sp = SecurityProtocolSASLPlaintext
	}

	switch sp {
	case SecurityProtocolPlaintext, SecurityProtocolSSL:
	case SecurityProtocolSASLPlaintext, SecurityProtocolSASLSSL:
		switch c.SASLMechanism {
		case SASLMechanismSCRAMSHA256, SASLMechanismSCRAMSHA512:
		default:
			return fmt.Errorf("kafka consumer: unsupported SASL mechanism %q for security protocol %q", c.SASLMechanism, sp)
		}
		if strings.TrimSpace(c.Username) == "" {
			return fmt.Errorf("kafka consumer: username is empty for security protocol %q", sp)
		}
		if c.Password == "" {
			return fmt.Errorf("kafka consumer: password is empty for security protocol %q", sp)
		}
	default:
		return fmt.Errorf("kafka consumer: unsupported security protocol %q", sp)
	}

	return nil
}

type KafkaPinger interface {
	Ping(ctx context.Context) error
}

func PingConsumerKafka(ctx context.Context, logger *zerolog.Logger, pinger KafkaPinger) error {
	return pingConsumerKafka(ctx, logger, pinger, KafkaPingTimeout, KafkaPingRetryDelay)
}

func pingConsumerKafka(
	ctx context.Context,
	logger *zerolog.Logger,
	pinger KafkaPinger,
	timeout, retryDelay time.Duration,
) error {
	if pinger == nil {
		return fmt.Errorf("kafka consumer: pinger is nil")
	}

	attempts := KafkaPingAttempts

	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		pingCtx, cancel := context.WithTimeout(ctx, timeout)
		err := pinger.Ping(pingCtx)
		cancel()
		if err == nil {
			return nil
		}

		lastErr = err
		if logger != nil {
			logger.Warn().
				Err(err).
				Int("attempt", attempt).
				Int("attempts", attempts).
				Msg("kafka consumer connectivity check failed")
		}

		if attempt == attempts {
			break
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("kafka consumer connectivity check canceled: %w", ctx.Err())
		case <-time.After(retryDelay):
		}
	}

	return fmt.Errorf("kafka consumer is unreachable after %d attempts: %w", attempts, lastErr)
}
